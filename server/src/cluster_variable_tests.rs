use nanobpmn_engine_core::DEFAULT_TENANT;
use serde_json::json;

use super::*;
use crate::rest::{CLUSTER_VARIABLE_MAX_METADATA_BYTES, cluster_variable_result};

fn store() -> ServerImpl {
    ServerImpl::default()
}

fn val(j: serde_json::Value) -> Value {
    json_to_value(&j)
}

#[tokio::test]
async fn create_rejects_a_duplicate_scope_and_name() {
    let s = store();
    assert!(
        s.cluster_variable_create(
            None,
            "region",
            val(json!("EMEA")),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_some()
    );
    // Same (scope, name) again -> false, which the handler maps to 409.
    assert!(
        s.cluster_variable_create(
            None,
            "region",
            val(json!("APAC")),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_none()
    );
    // The rejected create left the stored value untouched.
    assert_eq!(
        cluster_variable_value_string(&s.cluster_variable_get(None, "region").await.unwrap().value),
        "\"EMEA\""
    );
}

#[tokio::test]
async fn create_and_update_return_a_race_free_snapshot() {
    // Regression: the create/update handlers used to re-`get` the record
    // after releasing the mutation lock, so a concurrent DELETE between the
    // mutation and the lookup made `expect("just created"/"just updated")`
    // panic. `create`/`update` now return the stored snapshot taken while
    // the write lock is still held, so the response never depends on a
    // second lookup that a delete could lose.
    let s = store();

    let created = s
        .cluster_variable_create(
            Some("acme"),
            "region",
            val(json!("EMEA")),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .expect("create of a fresh (scope, name) returns the stored snapshot");
    assert_eq!(created.name, "region");
    assert_eq!(created.tenant_id.as_deref(), Some("acme"));
    assert_eq!(cluster_variable_value_string(&created.value), "\"EMEA\"");

    // A delete landing right after the mutation cannot invalidate the
    // snapshot already returned to the handler.
    assert!(
        s.cluster_variable_delete(Some("acme"), "region")
            .await
            .is_ok()
    );
    assert!(
        s.cluster_variable_get(Some("acme"), "region")
            .await
            .is_none()
    );
    assert_eq!(cluster_variable_value_string(&created.value), "\"EMEA\"");

    // Update returns its own post-mutation snapshot the same way.
    assert!(
        s.cluster_variable_create(
            None,
            "flag",
            val(json!(false)),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_some()
    );
    let updated = s
        .cluster_variable_update(
            None,
            "flag",
            val(json!(true)),
            ClusterVariableMetadata::new(),
        )
        .await
        .expect("update of an existing (scope, name) returns the stored snapshot");
    assert_eq!(cluster_variable_value_string(&updated.value), "true");
    assert!(s.cluster_variable_delete(None, "flag").await.is_ok());
    assert_eq!(cluster_variable_value_string(&updated.value), "true");
}

#[tokio::test]
async fn global_and_tenant_scopes_are_isolated() {
    let s = store();
    assert!(
        s.cluster_variable_create(
            None,
            "region",
            val(json!("global")),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_some()
    );
    assert!(
        s.cluster_variable_create(
            Some("acme"),
            "region",
            val(json!("acme")),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_some()
    );
    assert_eq!(s.cluster_variable_all().await.len(), 2);
    assert_eq!(
        cluster_variable_value_string(&s.cluster_variable_get(None, "region").await.unwrap().value),
        "\"global\""
    );
    assert_eq!(
        cluster_variable_value_string(
            &s.cluster_variable_get(Some("acme"), "region")
                .await
                .unwrap()
                .value
        ),
        "\"acme\""
    );
    // A lookup never crosses scopes.
    assert!(
        s.cluster_variable_get(Some("other"), "region")
            .await
            .is_none()
    );
}

#[tokio::test]
async fn update_requires_an_existing_entry() {
    let s = store();
    // Update of a missing var -> false, which the handler maps to 404.
    assert!(
        s.cluster_variable_update(None, "ghost", val(json!(1)), ClusterVariableMetadata::new())
            .await
            .ok()
            .is_none()
    );
    assert!(
        s.cluster_variable_create(
            None,
            "ghost",
            val(json!(1)),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_some()
    );
    assert!(
        s.cluster_variable_update(None, "ghost", val(json!(2)), ClusterVariableMetadata::new())
            .await
            .ok()
            .is_some()
    );
    assert_eq!(
        cluster_variable_value_string(&s.cluster_variable_get(None, "ghost").await.unwrap().value),
        "2"
    );
}

#[tokio::test]
async fn delete_reports_absence() {
    let s = store();
    assert!(!s.cluster_variable_delete(None, "nope").await.is_ok());
    assert!(
        s.cluster_variable_create(
            None,
            "nope",
            val(json!(true)),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_some()
    );
    assert!(s.cluster_variable_delete(None, "nope").await.is_ok());
    assert!(s.cluster_variable_get(None, "nope").await.is_none());
}

#[tokio::test]
async fn empty_object_value_round_trips() {
    let s = store();
    assert!(
        s.cluster_variable_create(
            None,
            "cfg",
            val(json!({})),
            None,
            ClusterVariableMetadata::new()
        )
        .await
        .ok()
        .is_some()
    );
    assert_eq!(
        cluster_variable_value_string(&s.cluster_variable_get(None, "cfg").await.unwrap().value),
        "{}"
    );
}

/// #1657: a REST mutation is a replicated command on EVERY partition —
/// the authoritative partition 0 plus an idempotent copy on each other one
/// — so each partition's FEEL resolution reads the same log-derived state
/// (no node-local host store), and a delete clears every copy.
#[tokio::test]
async fn mutations_land_in_every_partition_engine_state() {
    let s = build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        cluster::Topology::single(2),
    );
    assert!(
        s.cluster_variable_create(
            None,
            "region",
            val(json!("EMEA")),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .is_ok()
    );
    assert!(
        s.cluster_variable_create(
            Some(DEFAULT_TENANT),
            "tier",
            val(json!(2)),
            Some(models::ClusterVariableKindEnum::SecretReference),
            ClusterVariableMetadata::new(),
        )
        .await
        .is_ok()
    );
    assert!(
        s.cluster_variable_update(
            None,
            "region",
            val(json!("APAC")),
            ClusterVariableMetadata::new(),
        )
        .await
        .is_ok()
    );
    let states: Vec<_> = futures_util::future::join_all(
        s.engine
            .all()
            .iter()
            .map(|h| h.with(|j| j.engine().cluster_variables().clone())),
    )
    .await;
    assert_eq!(states.len(), 2);
    for state in &states {
        assert_eq!(
            state.get(None, "region").map(|v| v.value.clone()),
            Some(val(json!("APAC")))
        );
        let tier = state.get(Some(DEFAULT_TENANT), "tier").expect("fanned out");
        assert_eq!(tier.value, val(json!(2)));
        assert_eq!(
            tier.kind,
            nanobpmn_engine_core::ClusterVariableKind::SecretReference,
            "the kind is replicated with the value"
        );
    }
    // The fanned-out copy is never a 409 source: a second create is
    // validated only on the authoritative partition.
    assert_eq!(
        s.cluster_variable_create(
            None,
            "region",
            val(json!("x")),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .map(|_| ())
        .unwrap_err()
        .0,
        409
    );
    assert!(s.cluster_variable_delete(None, "region").await.is_ok());
    for h in s.engine.all() {
        assert!(
            h.with(|j| j.engine().cluster_variables().get(None, "region").is_none())
                .await
        );
    }
    assert_eq!(
        s.cluster_variable_delete(None, "region")
            .await
            .unwrap_err()
            .0,
        404
    );
}

#[tokio::test]
async fn result_projection_reports_scope_and_tenant() {
    let s = store();
    s.cluster_variable_create(
        None,
        "g",
        val(json!("x")),
        None,
        ClusterVariableMetadata::new(),
    )
    .await
    .ok();
    s.cluster_variable_create(
        Some("acme"),
        "t",
        val(json!("y")),
        None,
        ClusterVariableMetadata::new(),
    )
    .await
    .ok();
    let g = cluster_variable_result(&s.cluster_variable_get(None, "g").await.unwrap());
    assert_eq!(g.scope, models::ClusterVariableScopeEnum::Global);
    assert_eq!(g.tenant_id, types::Nullable::Null);
    assert_eq!(g.value, "\"x\"");
    let t = cluster_variable_result(&s.cluster_variable_get(Some("acme"), "t").await.unwrap());
    assert_eq!(t.scope, models::ClusterVariableScopeEnum::Tenant);
    assert_eq!(t.tenant_id, types::Nullable::Present("acme".to_string()));
}

#[tokio::test]
async fn search_result_truncates_long_values() {
    let s = store();
    let long = "a".repeat(VARIABLE_VALUE_PREVIEW_LEN + 50);
    s.cluster_variable_create(
        None,
        "big",
        val(json!(long)),
        None,
        ClusterVariableMetadata::new(),
    )
    .await
    .ok();
    let stored = s.cluster_variable_get(None, "big").await.unwrap();
    assert!(cluster_variable_search_result(&stored, true).is_truncated);
    assert!(!cluster_variable_search_result(&stored, false).is_truncated);
}

// ---- `search_cluster_variables_impl` handler tests ----------------------
//
// The above exercise the store/projection helpers; these drive the actual
// externally-facing search handler (filtering, sorting, paging) so spec
// mismatches in that logic can't slip through unnoticed.

/// Runs the search handler against `server`'s cluster-variable store and
/// unwraps the 200 result (any non-200 outcome is a test failure).
async fn run_search(
    server: &ServerImpl,
    truncate_values: Option<bool>,
    filter: Option<models::ClusterVariableSearchQueryFilterRequest>,
    sort: Option<Vec<models::ClusterVariableSearchQuerySortRequest>>,
    page: Option<models::SearchQueryPageRequest>,
) -> models::ClusterVariableSearchQueryResult {
    let query_params = models::SearchClusterVariablesQueryParams { truncate_values };
    let body = Some(models::ClusterVariableSearchQueryRequest { page, sort, filter });
    match server
            .search_cluster_variables_impl(&query_params, &body)
            .await
        {
            Ok(apis::cluster_variable::SearchClusterVariablesResponse::Status200_TheClusterVariableSearchResult(r)) => r,
            other => panic!("expected a 200 search result, got {other:?}"),
        }
}

fn name_filter(name: &str) -> models::ClusterVariableSearchQueryFilterRequest {
    models::ClusterVariableSearchQueryFilterRequest {
        name: Some(models::StringFilterProperty::String(name.to_string())),
        ..models::ClusterVariableSearchQueryFilterRequest::new()
    }
}

fn names(result: &models::ClusterVariableSearchQueryResult) -> Vec<String> {
    result.items.iter().map(|i| i.name.clone()).collect()
}

fn meta(j: serde_json::Value) -> ClusterVariableMetadata {
    serde_json::from_value(j).expect("valid metadata bag")
}

fn create_req(
    name: &str,
    metadata: Option<serde_json::Value>,
) -> models::CreateClusterVariableRequest {
    models::CreateClusterVariableRequest {
        name: name.to_string(),
        value: types::Object(json!("v")),
        metadata: metadata.map(meta),
        kind: None,
    }
}

fn update_req(metadata: Option<serde_json::Value>) -> models::UpdateClusterVariableRequest {
    models::UpdateClusterVariableRequest {
        value: types::Object(json!("v2")),
        metadata: metadata.map(meta),
    }
}

/// Camunda 8.10 metadata bag: stored on create and projected on every
/// result; an update REPLACES it (an omitted bag clears it — upstream
/// `UpdateClusterVariableTest.shouldOnlyPreserveKindFromStoredStateOnUpdate`).
#[tokio::test]
async fn metadata_round_trips_and_update_replaces_it() {
    use apis::cluster_variable::CreateGlobalClusterVariableResponse as Create;
    use apis::cluster_variable::GetGlobalClusterVariableResponse as Get;
    use apis::cluster_variable::UpdateGlobalClusterVariableResponse as Update;
    let server = ServerImpl::default();
    let Create::Status200_ClusterVariableCreated(created) = server
        .create_global_cluster_variable_impl(&create_req(
            "creds",
            Some(json!({"owner": "team-a", "ttl": 30})),
        ))
        .await
        .unwrap()
    else {
        panic!("expected 200");
    };
    assert_eq!(
        created.metadata,
        meta(json!({"owner": "team-a", "ttl": 30}))
    );
    let path = |n: &str| models::GetGlobalClusterVariablePathParams {
        name: n.to_string(),
    };
    let Get::Status200_ClusterVariableFound(got) = server
        .get_global_cluster_variable_impl(&path("creds"))
        .await
        .unwrap()
    else {
        panic!("expected 200");
    };
    assert_eq!(got.metadata, created.metadata);

    let upd = models::UpdateGlobalClusterVariablePathParams {
        name: "creds".to_string(),
    };
    let Update::Status200_ClusterVariableUpdatedSuccessfully(r) = server
        .update_global_cluster_variable_impl(&upd, &update_req(Some(json!({"owner": "team-b"}))))
        .await
        .unwrap()
    else {
        panic!("expected 200");
    };
    assert_eq!(
        r.metadata,
        meta(json!({"owner": "team-b"})),
        "update replaces the bag"
    );
    let Update::Status200_ClusterVariableUpdatedSuccessfully(r) = server
        .update_global_cluster_variable_impl(&upd, &update_req(None))
        .await
        .unwrap()
    else {
        panic!("expected 200");
    };
    assert!(r.metadata.is_empty(), "an omitted bag clears it");
}

/// The serialized-size cap (Camunda's default: 100 entries of a max-length
/// name plus a max-length value) is enforced on create and update; the
/// 100-entry cap is the generated `maxProperties` validator's.
#[tokio::test]
async fn oversized_metadata_is_rejected() {
    use apis::cluster_variable::CreateGlobalClusterVariableResponse as Create;
    use apis::cluster_variable::UpdateGlobalClusterVariableResponse as Update;
    let server = ServerImpl::default();
    let big = json!({"blob": "x".repeat(CLUSTER_VARIABLE_MAX_METADATA_BYTES)});
    assert!(matches!(
        server
            .create_global_cluster_variable_impl(&create_req("big", Some(big.clone())))
            .await
            .unwrap(),
        Create::Status400_TheProvidedDataIsNotValid(_)
    ));
    assert!(
        server.cluster_variable_get(None, "big").await.is_none(),
        "nothing stored"
    );
    assert!(matches!(
        server
            .create_global_cluster_variable_impl(&create_req("small", None))
            .await
            .unwrap(),
        Create::Status200_ClusterVariableCreated(_)
    ));
    let upd = models::UpdateGlobalClusterVariablePathParams {
        name: "small".to_string(),
    };
    assert!(matches!(
        server
            .update_global_cluster_variable_impl(&upd, &update_req(Some(big)))
            .await
            .unwrap(),
        Update::Status400_TheProvidedDataIsNotValid(_)
    ));
    assert_eq!(
        cluster_variable_value_string(
            &server
                .cluster_variable_get(None, "small")
                .await
                .unwrap()
                .value
        ),
        "\"v\"",
        "a rejected update leaves the variable untouched"
    );
}

/// #1296: a `kind: SECRET_REFERENCE` create is ACCEPTED (Camunda 8.10
/// `ClusterVariableKindEnum`), its value stored verbatim — the
/// `camunda.secrets.<name>` reference text round-trips through create, get
/// and search untouched (Nano never resolves it server-side), and the
/// stored `kind` is projected on every result.
#[tokio::test]
async fn secret_reference_kind_round_trips_verbatim() {
    use apis::cluster_variable::CreateGlobalClusterVariableResponse as Create;
    use apis::cluster_variable::CreateTenantClusterVariableResponse as CreateTenant;
    use apis::cluster_variable::GetGlobalClusterVariableResponse as Get;
    let server = ServerImpl::default();
    let mut req = create_req("api_token", None);
    req.value = types::Object(json!("camunda.secrets.API_TOKEN"));
    req.kind = Some(models::ClusterVariableKindEnum::SecretReference);
    let Create::Status200_ClusterVariableCreated(created) = server
        .create_global_cluster_variable_impl(&req)
        .await
        .unwrap()
    else {
        panic!("expected 200 for a SECRET_REFERENCE create");
    };
    assert_eq!(
        created.kind,
        models::ClusterVariableKindEnum::SecretReference
    );
    assert_eq!(
        created.value, "\"camunda.secrets.API_TOKEN\"",
        "the reference text is stored and returned verbatim, never resolved"
    );
    let path = models::GetGlobalClusterVariablePathParams {
        name: "api_token".to_string(),
    };
    let Get::Status200_ClusterVariableFound(got) = server
        .get_global_cluster_variable_impl(&path)
        .await
        .unwrap()
    else {
        panic!("expected 200");
    };
    assert_eq!(got.kind, models::ClusterVariableKindEnum::SecretReference);
    assert_eq!(got.value, "\"camunda.secrets.API_TOKEN\"");

    // Tenant-scoped create accepts the kind too.
    let tenant_path = models::CreateTenantClusterVariablePathParams {
        tenant_id: "acme".to_string(),
    };
    let CreateTenant::Status200_ClusterVariableCreated(created) = server
        .create_tenant_cluster_variable_impl(&tenant_path, &req)
        .await
        .unwrap()
    else {
        panic!("expected 200 for a tenant-scoped SECRET_REFERENCE create");
    };
    assert_eq!(
        created.kind,
        models::ClusterVariableKindEnum::SecretReference
    );

    // The replicated engine state carries the reference text through
    // unchanged — nothing resolved is ever handed to the engine.
    let state = server.cluster_variable_state().await;
    assert_eq!(
        state.get(None, "api_token").map(|v| v.value.clone()),
        Some(val(json!("camunda.secrets.API_TOKEN"))),
        "the engine state sees the reference text verbatim"
    );
}

/// PR #1670 review: an update's response (and the fan-out copy built from
/// it) must carry the variable's PRESERVED kind from the proposal's own
/// commit — never a live-state re-read, which a concurrent delete/recreate
/// could swap under it (combining the new value with a replacement's
/// kind). Pin the observable contract: updating a SECRET_REFERENCE
/// variable returns `kind: SECRET_REFERENCE` with the new value, and a
/// delete-then-recreate as JSON leaves the PRIOR update's response kind
/// untouched.
#[tokio::test]
async fn update_response_preserves_the_committed_kind() {
    use apis::cluster_variable::CreateGlobalClusterVariableResponse as Create;
    use apis::cluster_variable::DeleteGlobalClusterVariableResponse as Delete;
    use apis::cluster_variable::UpdateGlobalClusterVariableResponse as Update;
    let server = ServerImpl::default();
    let mut req = create_req("api_token", None);
    req.value = types::Object(json!("camunda.secrets.API_TOKEN"));
    req.kind = Some(models::ClusterVariableKindEnum::SecretReference);
    let Create::Status200_ClusterVariableCreated(_) = server
        .create_global_cluster_variable_impl(&req)
        .await
        .unwrap()
    else {
        panic!("expected 200 for a SECRET_REFERENCE create");
    };

    // The update response carries the preserved SECRET_REFERENCE kind with
    // the new value — derived from the update's own commit, not re-read.
    let upd = models::UpdateGlobalClusterVariablePathParams {
        name: "api_token".to_string(),
    };
    let mut update = update_req(None);
    update.value = types::Object(json!("camunda.secrets.ROTATED"));
    let Update::Status200_ClusterVariableUpdatedSuccessfully(r) = server
        .update_global_cluster_variable_impl(&upd, &update)
        .await
        .unwrap()
    else {
        panic!("expected 200 for the update");
    };
    assert_eq!(
        r.kind,
        models::ClusterVariableKindEnum::SecretReference,
        "an update preserves the stored kind"
    );
    assert_eq!(r.value, "\"camunda.secrets.ROTATED\"");

    // A delete/recreate as JSON changes the STORED kind, but the already
    // returned update response above is immutable — and the new state is
    // what later reads see.
    let del = models::DeleteGlobalClusterVariablePathParams {
        name: "api_token".to_string(),
    };
    let Delete::Status204_ClusterVariableDeletedSuccessfully = server
        .delete_global_cluster_variable_impl(&del)
        .await
        .unwrap()
    else {
        panic!("expected 204 for the delete");
    };
    let mut recreate = create_req("api_token", None);
    recreate.value = types::Object(json!({"endpoint": "https://api"}));
    let Create::Status200_ClusterVariableCreated(r) = server
        .create_global_cluster_variable_impl(&recreate)
        .await
        .unwrap()
    else {
        panic!("expected 200 for the recreate");
    };
    assert_eq!(r.kind, models::ClusterVariableKindEnum::Json);
    assert_eq!(r.value, "{\"endpoint\":\"https://api\"}");
}

/// #1640 harness: a server with an in-memory secret store, a
/// SECRET_REFERENCE cluster variable `apiCfg` and a JSON-kind `jsonCfg`
/// (both holding `camunda.secrets.TOKEN`), and a deployed service task
/// whose input mappings read them, a literal `camunda.secrets.<direct>`
/// path, and a process variable carrying reference text.
async fn secret_job_server(direct: &str) -> ServerImpl {
    secret_job_server_with(direct, Vec::new()).await
}

/// [`secret_job_server`] with extra process variables layered over the
/// default `bodyRef` request-body variable.
async fn secret_job_server_with(
    direct: &str,
    extra_vars: Vec<(&str, serde_json::Value)>,
) -> ServerImpl {
    use nanobpmn_engine_core::{IoMapping, Mapping};
    let server = ServerImpl {
        secret_store: Some(Arc::new(crate::secrets::MapSecretStore(
            std::collections::BTreeMap::from([
                ("TOKEN".to_string(), "s3cr3t".to_string()),
                ("DIRECT".to_string(), "direct-value".to_string()),
            ]),
        ))),
        ..ServerImpl::default()
    };
    for (name, kind) in [
        ("apiCfg", models::ClusterVariableKindEnum::SecretReference),
        ("jsonCfg", models::ClusterVariableKindEnum::Json),
    ] {
        let mut req = create_req(name, None);
        req.value = types::Object(json!("camunda.secrets.TOKEN"));
        req.kind = Some(kind);
        assert!(matches!(
                server
                    .create_global_cluster_variable_impl(&req)
                    .await
                    .unwrap(),
                apis::cluster_variable::CreateGlobalClusterVariableResponse::Status200_ClusterVariableCreated(_)
            ));
    }
    let m = |source: &str, target: &str| Mapping {
        source: source.to_string(),
        target: target.to_string(),
    };
    let process = ProcessBuilder::new("secrets")
        .start_event("s")
        .service_task("call", "call-api")
        .end_event("e")
        .connect("s", "call")
        .connect("call", "e")
        .with_io(
            "call",
            IoMapping {
                inputs: vec![
                    m("=apiCfg", "token"),
                    m(&format!("=camunda.secrets.{direct}"), "direct"),
                    m("=jsonCfg", "fromJson"),
                    m("=bodyRef", "fromBody"),
                    m("=apiCfg", "payload.auth"),
                    m("=bodyRef", "payload.other"),
                    m("=apiCfg", "overwritten"),
                    m("=bodyRef", "overwritten"),
                ],
                outputs: Vec::new(),
            },
        )
        .build()
        .unwrap();
    let names =
        std::collections::HashMap::from([("secrets".to_string(), "secrets.bpmn".to_string())]);
    server
        .deploy_resources_locally(
            vec![process],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .unwrap();
    server
        .create_for_stream(
            Some("secrets".into()),
            None,
            std::iter::once(("bodyRef", json!("camunda.secrets.TOKEN")))
                .chain(extra_vars)
                .map(|(name, value)| (name.to_string(), val(value)))
                .collect(),
        )
        .await
        .unwrap();
    server
}

async fn activate_secret_jobs(server: &ServerImpl) -> Vec<models::ActivatedJobResult> {
    use apis::job::ActivateJobsResponse as ActR;
    let mut req = models::JobActivationRequest::new("call-api".into(), 60_000, 10);
    req.request_timeout = Some(-1);
    match server.activate_jobs_impl(&req).await.unwrap() {
        ActR::Status200_TheListOfActivatedJobs(r) => r.jobs,
        other => panic!("expected 200, got {other:?}"),
    }
}

/// #1640: at job activation, trusted references (a SECRET_REFERENCE
/// cluster variable read by an input mapping, a literal
/// `camunda.secrets.<name>` path) are resolved into the worker payload;
/// untrusted ones (a JSON-kind cluster variable, a process variable) keep
/// their reference text; and nothing resolved reaches engine state.
#[tokio::test]
async fn job_activation_resolves_only_trusted_secret_references() {
    let server = secret_job_server("DIRECT").await;
    let jobs = activate_secret_jobs(&server).await;
    assert_eq!(jobs.len(), 1);
    let vars = &jobs[0].variables;
    assert_eq!(vars["token"].0, json!("s3cr3t"));
    assert_eq!(vars["direct"].0, json!("direct-value"));
    assert_eq!(vars["fromJson"].0, json!("camunda.secrets.TOKEN"));
    assert_eq!(vars["fromBody"].0, json!("camunda.secrets.TOKEN"));
    assert_eq!(
        vars["payload"].0,
        json!({"auth": "s3cr3t", "other": "camunda.secrets.TOKEN"}),
        "only the trusted path resolves — never a sibling holding equal text"
    );
    assert_eq!(
        vars["overwritten"].0,
        json!("camunda.secrets.TOKEN"),
        "a trusted target overwritten by a later untrusted mapping stays unresolved"
    );
    assert_eq!(
        vars["apiCfg"].0,
        json!("camunda.secrets.TOKEN"),
        "the bare cluster-variable overlay is not an input mapping: never resolved"
    );

    // Engine state (and so the journal/snapshot) still holds only the
    // reference text — the plaintext lives in the worker payload alone.
    let leaked = server.engine.all()[0]
        .with(|j| {
            format!(
                "{:?}",
                j.state()
                    .instances
                    .values()
                    .map(|i| (i.variables.clone(), i.scope_variables.clone()))
                    .collect::<Vec<_>>()
            )
        })
        .await;
    assert!(leaked.contains("camunda.secrets.TOKEN"));
    assert!(
        !leaked.contains("s3cr3t") && !leaked.contains("direct-value"),
        "a resolved secret must never be persisted in engine state: {leaked}"
    );
}

/// #1640: trust is fixed when the input mappings run. Deleting the
/// SECRET_REFERENCE cluster variable afterwards neither withholds the job
/// nor raises an incident; recreating a deleted root as JSON-kind cannot
/// retroactively distrust or trust anything either.
#[tokio::test]
async fn job_activation_uses_mapping_time_provenance_not_live_cluster_variables() {
    let server = secret_job_server("DIRECT").await;
    assert!(server.cluster_variable_delete(None, "apiCfg").await.is_ok());
    let jobs = activate_secret_jobs(&server).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].variables["token"].0, json!("s3cr3t"));
}

/// #2303: without operator opt-in (no secret store), activation leaves
/// every reference — trusted or missing — as its reference text and
/// raises no incident.
#[tokio::test]
async fn job_activation_without_opt_in_leaves_references_unresolved() {
    let mut server = secret_job_server("MISSING").await;
    server.secret_store = None;
    let jobs = activate_secret_jobs(&server).await;
    assert_eq!(jobs.len(), 1, "the job is delivered, not failed");
    let vars = &jobs[0].variables;
    assert_eq!(vars["token"].0, json!("camunda.secrets.TOKEN"));
    assert_eq!(vars["direct"].0, json!("camunda.secrets.MISSING"));
    let leaked = serde_json::to_string(&jobs[0].variables).expect("json");
    assert!(!leaked.contains("s3cr3t"), "no secret value: {leaked}");
}

/// #1640: a process variable shadowing the trusted cluster root (same
/// name, same reference text) is untrusted — the mapping read the
/// caller-supplied value, so it is never resolved.
#[tokio::test]
async fn job_activation_does_not_resolve_a_shadowing_process_variable() {
    let server =
        secret_job_server_with("DIRECT", vec![("apiCfg", json!("camunda.secrets.TOKEN"))]).await;
    let jobs = activate_secret_jobs(&server).await;
    assert_eq!(jobs.len(), 1);
    let vars = &jobs[0].variables;
    assert_eq!(vars["token"].0, json!("camunda.secrets.TOKEN"));
    assert_eq!(vars["payload"].0["auth"], json!("camunda.secrets.TOKEN"));
    assert_eq!(
        vars["direct"].0,
        json!("direct-value"),
        "a literal camunda.secrets path is unaffected by the shadow"
    );
}

/// #1640: an unresolvable trusted secret raises an incident on the element
/// with Zeebe's message instead of handing the worker the literal.
#[tokio::test]
async fn job_activation_with_missing_secret_raises_an_incident() {
    let server = secret_job_server("MISSING").await;
    let jobs = activate_secret_jobs(&server).await;
    assert!(jobs.is_empty(), "the job is withheld from the worker");
    let incidents = server.engine.all()[0]
        .with(|j| {
            j.state()
                .incidents
                .values()
                .map(|i| (i.element_id.clone(), i.reason.clone()))
                .collect::<Vec<_>>()
        })
        .await;
    assert_eq!(
            incidents,
            vec![(
                "call".to_string(),
                "Failed to resolve secret 'MISSING' from default. Ensure the secret exists and the store is available, then resolve the incident to retry.".to_string()
            )]
        );
    assert!(
        activate_secret_jobs(&server).await.is_empty(),
        "the failed job is no longer activatable"
    );
}

/// #1296: the `kind` search filter distinguishes the two kinds once
/// SECRET_REFERENCE variables exist (previously every variable was JSON, so
/// the SECRET_REFERENCE filter trivially matched nothing).
#[tokio::test]
async fn search_kind_filter_distinguishes_secret_references() {
    let server = ServerImpl::default();
    server
        .cluster_variable_create(
            None,
            "plain",
            val(json!(1)),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .ok();
    let mut req = create_req("token", None);
    req.value = types::Object(json!("camunda.secrets.TOKEN"));
    req.kind = Some(models::ClusterVariableKindEnum::SecretReference);
    assert!(matches!(
            server
                .create_global_cluster_variable_impl(&req)
                .await
                .unwrap(),
            apis::cluster_variable::CreateGlobalClusterVariableResponse::Status200_ClusterVariableCreated(_)
        ));

    let kind =
        |k: models::ClusterVariableKindEnum| models::ClusterVariableSearchQueryFilterRequest {
            kind: Some(models::ClusterVariableKindFilterProperty::ClusterVariableKindEnum(k)),
            ..models::ClusterVariableSearchQueryFilterRequest::new()
        };
    let r = run_search(
        &server,
        None,
        Some(kind(models::ClusterVariableKindEnum::Json)),
        None,
        None,
    )
    .await;
    assert_eq!(names(&r), vec!["plain"]);
    let r = run_search(
        &server,
        None,
        Some(kind(models::ClusterVariableKindEnum::SecretReference)),
        None,
        None,
    )
    .await;
    assert_eq!(names(&r), vec!["token"]);
    assert_eq!(
        r.items[0].value, "\"camunda.secrets.TOKEN\"",
        "search returns the reference text verbatim"
    );
}

#[tokio::test]
async fn search_filters_by_kind_and_metadata() {
    let server = ServerImpl::default();
    server
        .cluster_variable_create(
            None,
            "a",
            val(json!(1)),
            None,
            meta(json!({"owner": "team-a", "ttl": 30})),
        )
        .await
        .ok();
    server
        .cluster_variable_create(
            None,
            "b",
            val(json!(2)),
            None,
            meta(json!({"owner": "team-b", "ttl": "30"})),
        )
        .await
        .ok();
    server
        .cluster_variable_create(
            None,
            "c",
            val(json!(3)),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .ok();

    let kind =
        |k: models::ClusterVariableKindEnum| models::ClusterVariableSearchQueryFilterRequest {
            kind: Some(models::ClusterVariableKindFilterProperty::ClusterVariableKindEnum(k)),
            ..models::ClusterVariableSearchQueryFilterRequest::new()
        };
    let r = run_search(
        &server,
        None,
        Some(kind(models::ClusterVariableKindEnum::Json)),
        None,
        None,
    )
    .await;
    assert_eq!(r.page.total_items, 3, "every Nano variable is JSON");
    let r = run_search(
        &server,
        None,
        Some(kind(models::ClusterVariableKindEnum::SecretReference)),
        None,
        None,
    )
    .await;
    assert_eq!(r.page.total_items, 0);

    let by_meta = |key: &str, f: serde_json::Value| {
        let server = &server;
        let key = key.to_string();
        async move {
            let filter = models::ClusterVariableSearchQueryFilterRequest {
                metadata: Some(std::collections::HashMap::from([(
                    key,
                    serde_json::from_value::<models::AdvancedMetadataValueFilter>(f)
                        .expect("valid metadata filter"),
                )])),
                ..models::ClusterVariableSearchQueryFilterRequest::new()
            };
            let mut n = names(&run_search(server, None, Some(filter), None, None).await);
            n.sort();
            n
        }
    };
    assert_eq!(by_meta("owner", json!({"$eq": "team-a"})).await, vec!["a"]);
    assert_eq!(by_meta("owner", json!({"$neq": "team-a"})).await, vec!["b"]);
    assert_eq!(
        by_meta("owner", json!({"$like": "team-*"})).await,
        vec!["a", "b"]
    );
    assert_eq!(by_meta("owner", json!({"$exists": false})).await, vec!["c"]);
    assert_eq!(
        by_meta("owner", json!({"$in": ["team-b", "x"]})).await,
        vec!["b"]
    );
    // Type-strict: the number 30 is not the string "30", and numeric
    // ranges only match numbers.
    assert_eq!(by_meta("ttl", json!({"$eq": 30})).await, vec!["a"]);
    assert_eq!(by_meta("ttl", json!({"$eq": "30"})).await, vec!["b"]);
    assert_eq!(
        by_meta("ttl", json!({"$gt": 29, "$lte": 30})).await,
        vec!["a"]
    );
    assert!(by_meta("ttl", json!({"$lt": 30})).await.is_empty());
}

#[tokio::test]
async fn search_filters_by_scope_and_tenant() {
    let server = ServerImpl::default();
    server
        .cluster_variable_create(
            None,
            "region",
            val(json!("global")),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .ok();
    server
        .cluster_variable_create(
            Some("acme"),
            "region",
            val(json!("acme")),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .ok();
    server
        .cluster_variable_create(
            Some("beta"),
            "tier",
            val(json!(2)),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .ok();

    // scope = GLOBAL matches only the global-scoped variable.
    let global_only = models::ClusterVariableSearchQueryFilterRequest {
        scope: Some(
            models::ClusterVariableScopeFilterProperty::ClusterVariableScopeEnum(
                models::ClusterVariableScopeEnum::Global,
            ),
        ),
        ..models::ClusterVariableSearchQueryFilterRequest::new()
    };
    let r = run_search(&server, None, Some(global_only), None, None).await;
    assert_eq!(r.page.total_items, 1);
    assert_eq!(r.items[0].scope, models::ClusterVariableScopeEnum::Global);

    // scope = TENANT matches both tenant-scoped variables.
    let tenant_only = models::ClusterVariableSearchQueryFilterRequest {
        scope: Some(
            models::ClusterVariableScopeFilterProperty::ClusterVariableScopeEnum(
                models::ClusterVariableScopeEnum::Tenant,
            ),
        ),
        ..models::ClusterVariableSearchQueryFilterRequest::new()
    };
    let r = run_search(&server, None, Some(tenant_only), None, None).await;
    assert_eq!(r.page.total_items, 2);
    assert!(
        r.items
            .iter()
            .all(|i| i.scope == models::ClusterVariableScopeEnum::Tenant)
    );

    // tenantId filter narrows to a single tenant.
    let acme_only = models::ClusterVariableSearchQueryFilterRequest {
        tenant_id: Some(models::StringFilterProperty::String("acme".to_string())),
        ..models::ClusterVariableSearchQueryFilterRequest::new()
    };
    let r = run_search(&server, None, Some(acme_only), None, None).await;
    assert_eq!(names(&r), vec!["region".to_string()]);
    assert_eq!(
        r.items[0].tenant_id,
        types::Nullable::Present("acme".to_string())
    );
}

#[tokio::test]
async fn search_is_truncated_filter_is_independent_of_truncate_values() {
    let server = ServerImpl::default();
    let long = "a".repeat(VARIABLE_VALUE_PREVIEW_LEN + 50);
    server
        .cluster_variable_create(
            None,
            "big",
            val(json!(long)),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .ok();
    server
        .cluster_variable_create(
            None,
            "small",
            val(json!("x")),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .ok();

    // The `isTruncated` filter is a *storage* characteristic (spec), so it
    // must not depend on the response-only `truncateValues`. This in-memory
    // store never truncates at rest: `isTruncated: true` matches nothing and
    // `isTruncated: false` matches everything — identically for either
    // `truncateValues` setting.
    for truncate_values in [Some(true), Some(false), None] {
        let want_truncated = models::ClusterVariableSearchQueryFilterRequest {
            is_truncated: Some(true),
            ..models::ClusterVariableSearchQueryFilterRequest::new()
        };
        let r = run_search(&server, truncate_values, Some(want_truncated), None, None).await;
        assert_eq!(
            r.page.total_items, 0,
            "isTruncated=true must match no stored value (truncate_values={truncate_values:?})"
        );

        let want_untruncated = models::ClusterVariableSearchQueryFilterRequest {
            is_truncated: Some(false),
            ..models::ClusterVariableSearchQueryFilterRequest::new()
        };
        let r = run_search(&server, truncate_values, Some(want_untruncated), None, None).await;
        assert_eq!(
            r.page.total_items, 2,
            "isTruncated=false must match every stored value (truncate_values={truncate_values:?})"
        );
    }

    // The response *item's* `isTruncated` flag is the separate response-format
    // concept and still reflects `truncateValues` (true truncates the long one).
    let big = name_filter("big");
    let r = run_search(&server, Some(true), Some(big.clone()), None, None).await;
    assert!(
        r.items[0].is_truncated,
        "long value truncated in the response"
    );
    let r = run_search(&server, Some(false), Some(big), None, None).await;
    assert!(
        !r.items[0].is_truncated,
        "full value returned when truncateValues=false"
    );
}

#[tokio::test]
async fn search_sorts_and_paginates_with_a_stable_cursor() {
    let server = ServerImpl::default();
    for n in ["charlie", "alpha", "bravo"] {
        server
            .cluster_variable_create(None, n, val(json!(n)), None, ClusterVariableMetadata::new())
            .await
            .ok();
    }

    let sort_by_name_asc = vec![models::ClusterVariableSearchQuerySortRequest {
        field: "name".to_string(),
        order: Some(models::SortOrderEnum::Asc),
    }];

    // First page: one item, ascending by name -> "alpha".
    let page1 = run_search(
        &server,
        None,
        None,
        Some(sort_by_name_asc.clone()),
        Some(models::SearchQueryPageRequest::LimitPagination(
            models::LimitPagination { limit: Some(1) },
        )),
    )
    .await;
    assert_eq!(names(&page1), vec!["alpha".to_string()]);
    assert_eq!(page1.page.total_items, 3);
    let cursor = match &page1.page.end_cursor {
        types::Nullable::Present(c) => c.clone(),
        types::Nullable::Null => panic!("expected an end cursor to resume from"),
    };

    // Resuming from that cursor yields the next item in order ("bravo") with
    // no duplication or skipping — the cursor is stable across requests.
    let page2 = run_search(
        &server,
        None,
        None,
        Some(sort_by_name_asc.clone()),
        Some(models::SearchQueryPageRequest::CursorForwardPagination(
            models::CursorForwardPagination {
                after: Some(cursor.clone()),
                limit: Some(1),
            },
        )),
    )
    .await;
    assert_eq!(names(&page2), vec!["bravo".to_string()]);

    // Re-issuing the identical cursor request returns the identical page.
    let page2_again = run_search(
        &server,
        None,
        None,
        Some(sort_by_name_asc),
        Some(models::SearchQueryPageRequest::CursorForwardPagination(
            models::CursorForwardPagination {
                after: Some(cursor),
                limit: Some(1),
            },
        )),
    )
    .await;
    assert_eq!(names(&page2_again), names(&page2));
}

/// PR #1670 review: the mutation response must be the record THIS command
/// committed, derived from its own events — not a re-read of live state a
/// concurrent mutation could have changed in between.
#[tokio::test]
async fn mutation_returns_the_committed_record_from_its_own_events() {
    let s = store();
    let created = s
        .cluster_variable_create(
            None,
            "region",
            val(json!("EMEA")),
            None,
            ClusterVariableMetadata::new(),
        )
        .await
        .expect("create succeeds");
    assert_eq!(cluster_variable_value_string(&created.value), "\"EMEA\"");
    assert_eq!(created.kind, models::ClusterVariableKindEnum::Json);
    assert_ne!(created.id, 0, "the id is filled in from the apply");

    let mut metadata = ClusterVariableMetadata::new();
    metadata.insert(
        "owner".to_string(),
        models::ClusterVariableResultBaseMetadataValue::String("ops".to_string()),
    );
    let updated = s
        .cluster_variable_update(None, "region", val(json!("APAC")), metadata)
        .await
        .expect("update succeeds");
    assert_eq!(cluster_variable_value_string(&updated.value), "\"APAC\"");
    assert_eq!(
        updated.id, created.id,
        "an update preserves the id (and the response carries it)"
    );

    // A delete commits and reports `None` without any post-commit lookup.
    s.cluster_variable_delete(None, "region")
        .await
        .expect("delete succeeds");
    assert!(s.cluster_variable_get(None, "region").await.is_none());
}

#[test]
fn deploys_through_raft_fails_closed_before_partition_0_is_registered() {
    // #2224: the boot window (Raft configured, group not yet registered)
    // must not enable direct partition-0 deploy/suspension writes.
    assert!(super::deploys_through_raft_decision(false, true, true));
    assert!(super::deploys_through_raft_decision(true, false, false));
    assert!(!super::deploys_through_raft_decision(false, true, false));
    assert!(!super::deploys_through_raft_decision(false, false, true));
}

#[test]
fn partition0_legacy_resync_only_for_unmarked_non_owner_state() {
    // #2241: only a non-owner with unmarked local state resyncs.
    for bits in 0u8..8 {
        let (owns, has, marked) = (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0);
        assert_eq!(
            super::partition0_needs_legacy_resync(owns, has, marked),
            !owns && has && !marked,
            "owns={owns} has_state={has} marked={marked}"
        );
    }
}

/// #2241 adversarial finding: a [`super::P0Hosting::Fenced`] partition 0 is
/// unhosted after recovery, so both hosting loops (which share
/// `repair_partition0_or_bar_gc`) must latch `gc_recovery_incomplete` —
/// otherwise the node-wide GC sweep reaps the legacy partition's rows.
/// Non-fenced outcomes must leave the latch clear.
#[cfg(unix)]
#[test]
fn fenced_partition0_bars_the_gc_sweep() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, Ordering};
    let root = std::env::temp_dir().join(format!(
        "nano-p0-fenced-gc-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let raft = root.join("raft");
    let dir = raft.join("p0");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("log.bin"), b"legacy").unwrap();

    // Owner with legacy state is hosted (OwnerLegacy): latch stays clear.
    let latch = AtomicBool::new(false);
    assert_eq!(
        super::repair_partition0_or_bar_gc(Some(dir.clone()), true, &latch),
        super::P0Hosting::OwnerLegacy(dir.clone())
    );
    assert!(!latch.load(Ordering::Relaxed));

    std::fs::set_permissions(&raft, std::fs::Permissions::from_mode(0o555)).unwrap();
    let moved_ok = std::fs::rename(&dir, raft.join("probe")).is_ok();
    if moved_ok {
        // Running as root: permissions do not bar the rename.
        eprintln!("skipped fenced-path check: running as root");
        std::fs::rename(raft.join("probe"), &dir).unwrap();
    } else {
        assert_eq!(
            super::repair_partition0_or_bar_gc(Some(dir.clone()), false, &latch),
            super::P0Hosting::Fenced
        );
        assert!(
            latch.load(Ordering::Relaxed),
            "a fenced partition 0 must bar the GC sweep"
        );
    }
    std::fs::set_permissions(&raft, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// #2241: an UNREADABLE partition-0 dir is fenced, never treated as fresh
/// and stamped — a stamped unreadable legacy dir would later resume without
/// the replica resync or owner compaction.
#[cfg(unix)]
#[test]
fn unreadable_partition0_dir_is_fenced_not_stamped() {
    use std::os::unix::fs::PermissionsExt;
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-2241-unreadable-p0-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("raft").join("p0");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("log.bin"), b"legacy").unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read_dir(&dir).is_ok() {
        // Running as root: permissions do not bar reading, nothing to prove.
        eprintln!("skipped: running as root, read_dir ignores permissions");
    } else {
        for owns_p0 in [false, true] {
            assert_eq!(
                super::repair_legacy_partition0_log_dir(Some(dir.clone()), owns_p0),
                super::P0Hosting::Fenced,
                "owns_p0={owns_p0}"
            );
            assert!(
                !super::deploy_raft_log_marker(&dir).exists(),
                "an unreadable dir must never be stamped (owns_p0={owns_p0})"
            );
        }
    }
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// #2284 upgrade cutover: a NONZERO partition's legacy member directory
/// (its log predates deployments reaching it through its own log, so a
/// replay of its retained creates would miss their definitions) takes the
/// same repair as partition 0 — the static owner keeps its state for
/// compaction to a snapshot, a non-owner's state is moved aside so the
/// member resyncs from that snapshot, and a stamped dir resumes.
#[test]
fn legacy_nonzero_partition_dir_takes_the_snapshot_cutover() {
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-2284-legacy-p1-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("raft").join("p1");
    let legacy = |dir: &std::path::Path| {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("log.bin"), b"legacy").unwrap();
    };
    legacy(&dir);
    assert_eq!(
        super::repair_legacy_partition0_log_dir(Some(dir.clone()), true),
        super::P0Hosting::OwnerLegacy(dir.clone()),
        "the owner of partition 1 compacts its legacy log before replicating"
    );
    assert_eq!(
        super::repair_legacy_partition0_log_dir(Some(dir.clone()), false),
        super::P0Hosting::Host(Some(dir.clone()))
    );
    assert!(
        !dir.exists(),
        "a non-owner replica of partition 1 boots empty"
    );
    assert!(root.join("raft").join("p1.deploy-raft-log").exists());
    let moved: Vec<String> = std::fs::read_dir(root.join("raft"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("p1.legacy-"))
        .collect();
    assert_eq!(moved.len(), 1, "{moved:?}");
    legacy(&dir);
    assert_eq!(
        super::repair_legacy_partition0_log_dir(Some(dir.clone()), false),
        super::P0Hosting::Host(Some(dir.clone())),
        "a stamped partition-1 member resumes its state"
    );
    assert!(dir.join("log.bin").exists());
    let _ = std::fs::remove_dir_all(&root);
}

/// #2284 round 6: an install into a partition that lost quorum must not
/// hold `deploy_pipeline` forever. A stalled attempt becomes a retryable
/// 503 (the reconciler's deferral path); a prompt one passes through.
#[tokio::test(start_paused = true)]
async fn bounded_install_turns_a_stall_into_a_retryable_503() {
    let limit = std::time::Duration::from_secs(10);
    let stalled = super::bounded_install(limit, 3, std::future::pending()).await;
    assert_eq!(stalled.map_err(|(s, _)| s), Err(503));
    assert_eq!(
        super::bounded_install(limit, 3, async { Ok(()) }).await,
        Ok(())
    );
    let refused = super::bounded_install(limit, 3, async { Err((409, "x".into())) }).await;
    assert_eq!(refused.map_err(|(s, _)| s), Err(409));
}

/// #2284 review: an install targets the partition's CURRENT leader,
/// discovered through its replica set. In a four-node RF3 cluster node 0
/// can lead partition 0 without hosting partition 1 (replicas 1, 2, 3); with
/// node 1 down and node 2 leading, the candidates must reach node 2 and 3,
/// not retry the dead static owner forever.
#[test]
fn install_routes_reach_every_replica_not_only_the_static_owner() {
    use super::InstallRoute::{Local, Peer};
    // Node 0 hosts no member of partition 1.
    assert_eq!(
        super::install_route_candidates(0, None, &[1, 2, 3]),
        vec![Peer(1), Peer(2), Peer(3)]
    );
    // A hosted member that knows the leader tries it first.
    assert_eq!(
        super::install_route_candidates(3, Some(Some(2)), &[1, 2, 3]),
        vec![Peer(2), Peer(1), Local]
    );
    // This node leads: local only.
    assert_eq!(
        super::install_route_candidates(2, Some(Some(2)), &[1, 2, 3]),
        vec![Local]
    );
    // Leader unknown mid-election: every replica, this one included.
    assert_eq!(
        super::install_route_candidates(1, Some(None), &[1, 2, 3]),
        vec![Local, Peer(2), Peer(3)]
    );
}

/// #2279 review: deleting from node 0 (outside partition 1's replica set
/// [1, 2, 3]) while follower 1 (the static owner) is reachable and node 2
/// leads — the fence must move past follower 1's 503 to node 2, and stop
/// on a definitive 409.
#[test]
fn deletion_copy_moves_past_a_follower_owner_to_the_leader() {
    use super::InstallRoute::Peer;
    let candidates = super::install_route_candidates(0, None, &[1, 2, 3]);
    assert_eq!(candidates.first(), Some(&Peer(1)));
    assert!(candidates.contains(&Peer(2)));
    assert!(super::route_tries_next_candidate(503));
    assert!(super::route_tries_next_candidate(500));
    assert!(!super::route_tries_next_candidate(409));
    assert!(!super::route_tries_next_candidate(404));
}

/// #2241 legacy-state regression: a pre-#2229 partition-0 replica
/// directory on a non-owner is moved aside (kept, never deleted) so the
/// member boots empty and installs the owner's state; the owner, a marked
/// directory and an absent directory are left untouched; the marker is
/// idempotent and makes the next boot resume.
#[test]
fn legacy_partition0_replica_dir_is_moved_aside_on_a_non_owner() {
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-2241-legacy-p0-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("raft").join("p0");
    let legacy = |dir: &std::path::Path| {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("log.bin"), b"legacy").unwrap();
    };
    let asides = |root: &std::path::Path| -> Vec<String> {
        std::fs::read_dir(root.join("raft"))
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.starts_with("p0.legacy-"))
                    .collect()
            })
            .unwrap_or_default()
    };

    // In-memory member: nothing to repair.
    assert_eq!(
        super::repair_legacy_partition0_log_dir(None, false),
        super::P0Hosting::Host(None)
    );

    // Absent dir (a fresh node): hosted as-is, nothing moved.
    assert_eq!(
        super::repair_legacy_partition0_log_dir(Some(dir.clone()), false),
        super::P0Hosting::Host(Some(dir.clone()))
    );
    assert!(asides(&root).is_empty());
    assert!(
        super::deploy_raft_log_marker(&dir).exists(),
        "a hosted dir is stamped BEFORE hosting, so a voter is never unmarked"
    );
    std::fs::remove_file(super::deploy_raft_log_marker(&dir)).unwrap();

    // The owner keeps its legacy state: it is the authoritative copy.
    legacy(&dir);
    assert_eq!(
        super::repair_legacy_partition0_log_dir(Some(dir.clone()), true),
        super::P0Hosting::OwnerLegacy(dir.clone())
    );
    assert!(dir.join("log.bin").exists(), "the owner's state is kept");

    // A non-owner's unmarked state is moved aside, intact.
    assert_eq!(
        super::repair_legacy_partition0_log_dir(Some(dir.clone()), false),
        super::P0Hosting::Host(Some(dir.clone()))
    );
    assert!(!dir.exists(), "the member boots from an empty dir");
    assert!(
        super::deploy_raft_log_marker(&dir).exists(),
        "the moved-aside member is stamped before it is hosted"
    );
    let moved = asides(&root);
    assert_eq!(moved.len(), 1, "moved aside exactly once: {moved:?}");
    assert!(
        root.join("raft").join(&moved[0]).join("log.bin").exists(),
        "the legacy state is kept for the operator"
    );

    // Once stamped, a later boot resumes its (new-format) state.
    legacy(&dir);
    super::write_deploy_raft_log_marker(&dir).unwrap();
    super::write_deploy_raft_log_marker(&dir).unwrap();
    assert!(root.join("raft").join("p0.deploy-raft-log").exists());
    assert_eq!(
        super::repair_legacy_partition0_log_dir(Some(dir.clone()), false),
        super::P0Hosting::Host(Some(dir.clone()))
    );
    assert!(dir.join("log.bin").exists(), "a marked member resumes");
    assert_eq!(asides(&root).len(), 1);

    // A FAILED move fences partition 0 (not hosted) and leaves it unmarked, so
    // the caller does not stamp the marker and the next boot retries.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::remove_file(super::deploy_raft_log_marker(&dir));
        let raft = root.join("raft");
        std::fs::set_permissions(&raft, std::fs::Permissions::from_mode(0o555)).unwrap();
        let moved_ok = std::fs::rename(&dir, raft.join("probe")).is_ok();
        if moved_ok {
            // Running as root: permissions do not bar the rename.
            eprintln!("skipped fenced-path check: running as root");
            std::fs::rename(raft.join("probe"), &dir).unwrap();
        } else {
            assert_eq!(
                super::repair_legacy_partition0_log_dir(Some(dir.clone()), false),
                super::P0Hosting::Fenced
            );
            assert!(
                dir.join("log.bin").exists(),
                "the legacy state is left in place, unhosted"
            );
        }
        std::fs::set_permissions(&raft, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(
            !super::deploy_raft_log_marker(&dir).exists(),
            "left unmarked"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// #2241 review: a marker that cannot be stamped before hosting fences
/// partition 0 instead of hosting an unmarked voter that a later boot
/// would move aside (losing acknowledged writes / its vote).
#[cfg(unix)]
#[test]
fn partition0_marker_write_failure_fences_instead_of_hosting_unmarked() {
    use std::os::unix::fs::PermissionsExt;
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-2241-marker-fail-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let raft = root.join("raft");
    std::fs::create_dir_all(&raft).unwrap();
    let dir = raft.join("p0");
    std::fs::set_permissions(&raft, std::fs::Permissions::from_mode(0o555)).unwrap();
    let writable = std::fs::File::create(raft.join("probe")).is_ok();
    if !writable {
        for owns in [false, true] {
            assert_eq!(
                super::repair_legacy_partition0_log_dir(Some(dir.clone()), owns),
                super::P0Hosting::Fenced,
                "owns_p0={owns}"
            );
        }
    }
    std::fs::set_permissions(&raft, std::fs::Permissions::from_mode(0o755)).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

/// #2241 review: a crash between the marker's temp write and its rename
/// (and a torn marker) must never get acknowledged member state classified
/// as legacy and moved aside: with state it fences, on a fresh dir it
/// restamps. A completed stamp is atomic and valid.
#[test]
fn interrupted_or_torn_partition0_marker_fails_closed_with_state() {
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-2241-torn-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let dir = root.join("raft").join("p0");
    let reset = |with_state: bool| {
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("raft")).unwrap();
        if with_state {
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("log.bin"), b"acked").unwrap();
        }
    };
    let tears: [&dyn Fn(); 2] = [
        // Crash between the temp write and the rename.
        &|| super::write_deploy_raft_log_marker_staged(&dir, false).unwrap(),
        // A marker whose content was torn.
        &|| std::fs::write(super::deploy_raft_log_marker(&dir), b"nanobpmn dep").unwrap(),
    ];
    for tear in tears {
        for owns in [false, true] {
            reset(true);
            tear();
            assert_eq!(
                super::read_deploy_raft_log_marker(&dir),
                super::MarkerState::Torn
            );
            assert_eq!(
                super::repair_legacy_partition0_log_dir(Some(dir.clone()), owns),
                super::P0Hosting::Fenced,
                "owns_p0={owns}"
            );
            assert!(dir.join("log.bin").exists(), "state is never moved aside");
            // Fresh dir: nothing to lose, so the stamp is simply redone.
            reset(false);
            tear();
            assert_eq!(
                super::repair_legacy_partition0_log_dir(Some(dir.clone()), owns),
                super::P0Hosting::Host(Some(dir.clone()))
            );
            assert_eq!(
                super::read_deploy_raft_log_marker(&dir),
                super::MarkerState::Valid
            );
            assert!(!super::deploy_raft_log_marker_tmp(&dir).exists());
        }
    }
    reset(false);
    assert_eq!(
        super::read_deploy_raft_log_marker(&dir),
        super::MarkerState::Absent
    );
    super::write_deploy_raft_log_marker(&dir).unwrap();
    assert_eq!(
        super::read_deploy_raft_log_marker(&dir),
        super::MarkerState::Valid
    );
    assert!(!super::deploy_raft_log_marker_tmp(&dir).exists());
    let _ = std::fs::remove_dir_all(&root);
}

/// #2241 review: a legacy owner whose compaction left no durable snapshot
/// (or one short of the compacted index) refuses with an explicit error
/// instead of stamping the marker and replicating the legacy log.
#[test]
fn missing_legacy_deployment_snapshot_refuses_explicitly() {
    let dir = std::path::Path::new("/data/raft/p0");
    let missing = super::legacy_owner_snapshot_check(7, None, dir).unwrap_err();
    assert!(
        missing.to_string().contains("snapshot is missing"),
        "{missing}"
    );
    let stale = super::legacy_owner_snapshot_check(7, Some(6), dir).unwrap_err();
    assert!(stale.to_string().contains("short of"), "{stale}");
    assert_eq!(
        super::legacy_owner_snapshot_check(7, Some(7), dir).unwrap(),
        7
    );
    assert_eq!(
        super::legacy_owner_snapshot_check(7, Some(9), dir).unwrap(),
        7
    );
    // Adversarial review: nothing compacted (applied 0) needs no snapshot,
    // otherwise such a legacy owner would stay fenced on every boot.
    assert_eq!(super::legacy_owner_snapshot_check(0, None, dir).unwrap(), 0);
    assert_eq!(
        super::legacy_owner_snapshot_check(0, Some(0), dir).unwrap(),
        0
    );
    // The real probe: no pointer in an empty dir means "missing".
    let empty = std::env::temp_dir().join(format!("nanobpmn-2241-nosnap-{}", std::process::id()));
    std::fs::create_dir_all(&empty).unwrap();
    assert_eq!(crate::raft::durable_snapshot_index(&empty), None);
    let _ = std::fs::remove_dir_all(&empty);
}

#[test]
fn legacy_deploy_source_is_the_partition_that_journaled_the_copy() {
    // #2284 round 8: six partitions on three nodes (round-robin owners).
    // Node 0 journals deployments under partition 0; nodes 1 and 2 under
    // their lowest owned partition (1, 2), holding 4 / 5 only in memory —
    // so the legacy cutover of 4 / 5 must restore from 1 / 2, never skip.
    let topo = |node: u64| -> Vec<u64> { (0..6u64).filter(|p| p % 3 == node).collect() };
    assert_eq!(super::legacy_deploy_source_partition(&topo(0)), Some(0));
    assert_eq!(super::legacy_deploy_source_partition(&topo(1)), Some(1));
    assert_eq!(super::legacy_deploy_source_partition(&topo(2)), Some(2));
    // Order-independent, and a node owning nothing has no source.
    assert_eq!(super::legacy_deploy_source_partition(&[4, 1]), Some(1));
    assert_eq!(super::legacy_deploy_source_partition(&[]), None);
}

#[test]
fn log_deployed_partitions_is_every_partition_exactly_when_deploys_go_through_raft() {
    // #2241, #2284: recovery/rebuild seeding exclusion derives from the
    // same decision as the deploy path, for every input: under Raft every
    // partition takes its deployments through its own log.
    for n in [1u64, 2, 4] {
        for bits in 0u8..8 {
            let (a, b, c) = (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0);
            let expected: Vec<u64> = if b || super::deploys_through_raft_decision(a, b, c) {
                (0..n).collect()
            } else {
                Vec::new()
            };
            assert_eq!(super::log_deployed_partitions(a, b, c, n), expected);
        }
    }
}

/// PR #1670 review: after a failover this node can LEAD a partition it does
/// not statically own, and the post-apply read-back must reach that
/// partition's Raft replica actor via `engine_handle_for` — not
/// `local_for_partition`, which returns `None` for a promoted partition and
/// would report the committed write as an error. The non-Raft apply funnel
/// cannot target a non-owned partition in a test (its `by_key` falls back to
/// an owned actor), so this pins the accessor contract the fix relies on:
/// `engine_handle_for` serves a led-but-not-owned partition from its replica
/// actor where `local_for_partition` does not.
#[tokio::test]
async fn engine_handle_for_reaches_a_promoted_partitions_replica_actor() {
    // This node owns partition 0 and merely REPLICATES partition 1.
    let owned = Journal::in_memory_partition(0);
    let mut replica = Journal::in_memory_partition(1);
    // Seed the replica (as its replicated apply would) with the variable the
    // promoted partition holds, so the read-back has something to find.
    let (_events, seed_commit) = replica
        .apply_command_at(
            Command::CreateClusterVariable {
                tenant_id: None,
                name: "promoted".to_string(),
                value: val(json!(42)),
                kind: nanobpmn_engine_core::ClusterVariableKind::Json,
                metadata: Default::default(),
                distributed: true,
                revision: 0,
            },
            1,
        )
        .expect("seed the replica's cluster variable");
    seed_commit.blocking_wait();
    let replica_id = replica
        .engine()
        .cluster_variables()
        .get(None, "promoted")
        .map(|v| v.id);
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 2,
        observers: Vec::new(),
    });
    let server = build_server_in_memory(vec![owned], topology);
    // As raft_bootstrap would: host the follower replica engine for p1.
    let replica_handle = DeepthiHandle::spawn(replica, 1, None);
    server
        .raft_replicas
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(1, replica_handle);

    // The pre-fix accessor finds nothing for the non-owned partition…
    assert!(
        server.engine.local_for_partition(1).is_none(),
        "partition 1 is not statically owned here"
    );
    // …but the F5 accessor reaches its replica actor and reads the value.
    let handle = server
        .engine_handle_for(1)
        .expect("engine_handle_for serves a led-but-not-owned partition");
    let read = handle
        .with(|j| {
            j.engine()
                .cluster_variables()
                .get(None, "promoted")
                .map(|v| (v.id, cluster_variable_value_string(&v.value)))
        })
        .await;
    assert_eq!(
        read,
        replica_id.map(|id| (id, "42".to_string())),
        "the replica actor serves partition 1's cluster variable"
    );
}

// ---- #3606: ordered, durable cross-partition distribution ----

fn two_partitions() -> ServerImpl {
    build_server_in_memory(
        vec![
            Journal::in_memory_partition(0),
            Journal::in_memory_partition(1),
        ],
        cluster::Topology::single(2),
    )
}

async fn value_on(s: &ServerImpl, p: u64, name: &'static str) -> Option<String> {
    s.engine_handle_for(p)
        .expect("partition hosted")
        .with(move |j| {
            j.engine()
                .cluster_variables()
                .get(None, name)
                .map(|v| cluster_variable_value_string(&v.value))
        })
        .await
}

async fn pending_on_p0(s: &ServerImpl) -> usize {
    s.engine_handle_for(0)
        .expect("partition 0 hosted")
        .with(|j| j.engine().pending_distributions().len())
        .await
}

fn create_cmd(name: &str, value: serde_json::Value) -> Command {
    Command::CreateClusterVariable {
        tenant_id: None,
        name: name.to_string(),
        value: val(value),
        kind: nanobpmn_engine_core::ClusterVariableKind::Json,
        metadata: Default::default(),
        distributed: false,
        revision: 0,
    }
}

/// A write is distributed and acknowledged before the gateway answers: no
/// pending distribution is left behind on partition 0.
#[tokio::test]
async fn a_write_is_distributed_and_acknowledged() {
    let s = two_partitions();
    s.cluster_variable_mutate(create_cmd("a", json!(1)))
        .await
        .expect("create");
    assert_eq!(value_on(&s, 1, "a").await.as_deref(), Some("1"));
    assert_eq!(pending_on_p0(&s).await, 0);
}

/// The durability defect: partition 0 committed but the fan-out never ran
/// (a crash between the commit and the copies). The write stays pending on
/// partition 0 and the resumer's distributor converges partition 1.
#[tokio::test]
async fn an_interrupted_distribution_is_resumed_from_partition_0() {
    let s = two_partitions();
    // Commit on partition 0 only — exactly what survives a crash right
    // after the authoritative proposal.
    s.commit_cluster_variable_local(0, create_cmd("a", json!("v1")))
        .await
        .expect("commit on partition 0");
    s.commit_cluster_variable_local(
        0,
        Command::UpdateClusterVariable {
            tenant_id: None,
            name: "a".into(),
            value: val(json!("v2")),
            metadata: Default::default(),
        },
    )
    .await
    .expect("update on partition 0");
    assert_eq!(value_on(&s, 1, "a").await, None, "never fanned out");
    assert_eq!(
        pending_on_p0(&s).await,
        1,
        "one pending record, latest revision"
    );
    assert_eq!(s.distribute_pending().await, Ok(1));
    assert_eq!(value_on(&s, 1, "a").await.as_deref(), Some("\"v2\""));
    assert_eq!(pending_on_p0(&s).await, 0);
    // A second drain is a no-op.
    assert_eq!(s.distribute_pending().await, Ok(0));
}

/// A stale copy delivered late (a slower gateway's, or a legacy one from a
/// pre-#3606 gateway during a rolling upgrade) never overwrites a newer
/// value, and a stale update never resurrects a deleted variable.
#[tokio::test]
async fn stale_copies_reaching_a_partition_late_never_win() {
    let s = two_partitions();
    s.cluster_variable_mutate(create_cmd("a", json!("v1")))
        .await
        .expect("create");
    let stale = |revision| Command::CreateClusterVariable {
        tenant_id: None,
        name: "a".to_string(),
        value: val(json!("stale")),
        kind: nanobpmn_engine_core::ClusterVariableKind::Json,
        metadata: Default::default(),
        distributed: true,
        revision,
    };
    s.cluster_variable_mutate(Command::UpdateClusterVariable {
        tenant_id: None,
        name: "a".into(),
        value: val(json!("v2")),
        metadata: Default::default(),
    })
    .await
    .expect("update");
    for revision in [0, 1] {
        s.apply_cluster_variable_on(1, stale(revision))
            .await
            .expect("a stale copy is an accepted no-op");
    }
    assert_eq!(value_on(&s, 1, "a").await.as_deref(), Some("\"v2\""));
    s.cluster_variable_mutate(Command::DeleteClusterVariable {
        tenant_id: None,
        name: "a".into(),
        distributed: false,
        revision: 0,
    })
    .await
    .expect("delete");
    s.apply_cluster_variable_on(1, stale(2))
        .await
        .expect("a stale copy is an accepted no-op");
    assert_eq!(value_on(&s, 1, "a").await, None, "tombstone holds");
}

/// Opens a two-partition server on durable per-partition journals under
/// `dir`, recovering whatever an earlier server left there.
fn two_durable_partitions(dir: &std::path::Path) -> ServerImpl {
    let journals = [0u64, 1]
        .iter()
        .map(|p| Journal::open_partition(dir.join(format!("p{p}.log")), *p).expect("journal"))
        .collect();
    build_server_in_memory(journals, cluster::Topology::single(2))
}

/// Waits until every journal write enqueued so far is durable on both
/// partitions. `pending_on_p0` observes engine state, which the journal
/// applies before the write is durable, and the resumer task keeps a server
/// clone alive, so dropping the test's handle neither closes nor flushes the
/// writers. Taking the distribution lock first waits out any in-flight
/// resumer attempt, so its acknowledgement is enqueued before the barrier.
async fn await_journals_durable(s: &ServerImpl) {
    let _serial = s.config_distribution.lock().await;
    for p in [0u64, 1] {
        let barrier = s
            .engine_handle_for(p)
            .expect("partition hosted")
            .with(|j| j.barrier())
            .await;
        assert!(
            barrier.wait_durable().await,
            "partition {p} journal durable"
        );
    }
}

/// #3734: a distribution interrupted by a crash survives a restart. The
/// pending record is recovered from partition 0's journal, and the
/// background resumer alone — no client write, no manual drain — converges
/// partition 1 and clears the record.
#[tokio::test]
async fn the_resumer_converges_a_distribution_recovered_after_restart() {
    let dir = std::env::temp_dir().join(format!(
        "nano-3734-resume-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    {
        let s = two_durable_partitions(&dir);
        // Durable commit on partition 0 only: the crash point between the
        // authoritative proposal and the fan-out.
        s.commit_cluster_variable_local(0, create_cmd("a", json!("v1")))
            .await
            .expect("commit on partition 0");
        assert_eq!(pending_on_p0(&s).await, 1);
        assert_eq!(value_on(&s, 1, "a").await, None);
    }
    let s = two_durable_partitions(&dir);
    assert_eq!(pending_on_p0(&s).await, 1, "pending record recovered");
    assert_eq!(value_on(&s, 1, "a").await, None, "never fanned out");
    s.spawn_distribution_resumer();
    let deadline =
        tokio::time::Instant::now() + crate::config_distribution::DISTRIBUTION_RESUME_INTERVAL * 6;
    while pending_on_p0(&s).await != 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the resumer never drained the recovered distribution"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(value_on(&s, 1, "a").await.as_deref(), Some("\"v1\""));
    await_journals_durable(&s).await;
    drop(s);
    // The acknowledgement and the copy are durable: a further restart
    // recovers the converged state, with nothing left pending.
    let s = two_durable_partitions(&dir);
    assert_eq!(pending_on_p0(&s).await, 0);
    assert_eq!(value_on(&s, 1, "a").await.as_deref(), Some("\"v1\""));
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}
