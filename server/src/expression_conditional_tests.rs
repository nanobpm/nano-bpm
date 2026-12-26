use super::*;

fn server() -> ServerImpl {
    build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1))
}

fn vars(
    pairs: &[(&str, serde_json::Value)],
) -> Option<types::Nullable<std::collections::HashMap<String, types::Object>>> {
    let map = pairs
        .iter()
        .map(|(k, v)| (k.to_string(), types::Object(v.clone())))
        .collect();
    Some(types::Nullable::Present(map))
}

async fn eval_ok(
    srv: &ServerImpl,
    expr: &str,
    variables: Option<types::Nullable<std::collections::HashMap<String, types::Object>>>,
) -> serde_json::Value {
    use apis::expression::EvaluateExpressionResponse as Resp;
    let body = models::ExpressionEvaluationRequest {
        expression: expr.to_string(),
        tenant_id: None,
        scope_key: None,
        variables,
    };
    match srv.evaluate_expression_impl(&body).await.unwrap() {
        Resp::Status200_ExpressionEvaluatedSuccessfully(r) => {
            assert_eq!(r.expression, expr, "result echoes the evaluated expression");
            assert!(r.warnings.is_empty(), "successful eval carries no warnings");
            match r.result {
                types::Nullable::Present(o) => o.0,
                types::Nullable::Null => serde_json::Value::Null,
            }
        }
        other => panic!("expected 200 for '{expr}', got {other:?}"),
    }
}

/// The expression-evaluation spec matrix: literals, arithmetic, string
/// concatenation, boolean logic, null, variable reads, nested property
/// access, list filters, context literals, date functions and if-then-else
/// all evaluate to the expected FEEL result.
#[tokio::test]
async fn expression_evaluation_covers_the_feel_matrix() {
    let srv = server();
    // Literals + arithmetic (operator precedence + decimal division).
    assert_eq!(
        eval_ok(&srv, "=2 + 3 * 4", None).await,
        serde_json::json!(14)
    );
    assert_eq!(eval_ok(&srv, "=10 / 4", None).await, serde_json::json!(2.5));
    // String concatenation.
    assert_eq!(
        eval_ok(&srv, "=\"foo\" + \"bar\"", None).await,
        serde_json::json!("foobar")
    );
    // Boolean logic + null handling.
    assert_eq!(
        eval_ok(&srv, "=true and false", None).await,
        serde_json::json!(false)
    );
    assert_eq!(eval_ok(&srv, "=null", None).await, serde_json::Value::Null);
    // Variable reads.
    assert_eq!(
        eval_ok(
            &srv,
            "=x + y",
            vars(&[("x", serde_json::json!(10)), ("y", serde_json::json!(20))])
        )
        .await,
        serde_json::json!(30)
    );
    // Nested / deep property access.
    assert_eq!(
        eval_ok(&srv, "=a.b", vars(&[("a", serde_json::json!({"b": 5}))])).await,
        serde_json::json!(5)
    );
    // List filter.
    assert_eq!(
        eval_ok(&srv, "=[1,2,3,4][item > 2]", None).await,
        serde_json::json!([3, 4])
    );
    // Context literal.
    assert_eq!(
        eval_ok(&srv, "={p: 1, q: 2}", None).await,
        serde_json::json!({"p": 1, "q": 2})
    );
    // Date function.
    assert_eq!(
        eval_ok(&srv, "=date(\"2020-01-01\")", None).await,
        serde_json::json!("2020-01-01")
    );
    // if-then-else.
    assert_eq!(
        eval_ok(
            &srv,
            "=if x > 5 then \"big\" else \"small\"",
            vars(&[("x", serde_json::json!(10))])
        )
        .await,
        serde_json::json!("big")
    );
}

/// An unparseable / invalid expression maps to a well-formed `400`
/// invalid-argument `ProblemDetail`, never a `500`.
#[tokio::test]
async fn invalid_expression_is_a_400_not_a_500() {
    use apis::expression::EvaluateExpressionResponse as Resp;
    let srv = server();
    let body = models::ExpressionEvaluationRequest {
        expression: "=this is not valid $$".to_string(),
        tenant_id: None,
        scope_key: None,
        variables: None,
    };
    match srv.evaluate_expression_impl(&body).await.unwrap() {
        Resp::Status400_TheProvidedDataIsNotValid(p) => {
            assert_eq!(p.status, 400);
            assert_eq!(p.title, "INVALID_ARGUMENT");
        }
        other => panic!("expected 400 for an invalid expression, got {other:?}"),
    }
}

/// An explicit `"variables": null` is accepted as "no variables" (not a
/// deserialisation/500), and a reference to a variable that is absent from the
/// context resolves to FEEL `null` (unknown variables are `null`, not an
/// error), so the evaluation still succeeds with a `200`.
#[tokio::test]
async fn expression_variables_null_and_missing_reference() {
    use apis::expression::EvaluateExpressionResponse as Resp;
    let srv = server();
    // Explicit null variables + a self-contained literal still evaluates.
    let body = models::ExpressionEvaluationRequest {
        expression: "=1 + 1".to_string(),
        tenant_id: None,
        scope_key: None,
        variables: Some(types::Nullable::Null),
    };
    match srv.evaluate_expression_impl(&body).await.unwrap() {
        Resp::Status200_ExpressionEvaluatedSuccessfully(r) => {
            assert_eq!(
                match r.result {
                    types::Nullable::Present(o) => o.0,
                    types::Nullable::Null => serde_json::Value::Null,
                },
                serde_json::json!(2)
            );
        }
        other => panic!("expected 200, got {other:?}"),
    }
    // A reference to a variable that was never supplied resolves to FEEL
    // `null` rather than erroring — lock that in so a future change to the
    // embedded evaluator can't silently start returning 400/500 here.
    let body = models::ExpressionEvaluationRequest {
        expression: "=missingVar".to_string(),
        tenant_id: None,
        scope_key: None,
        variables: Some(types::Nullable::Null),
    };
    match srv.evaluate_expression_impl(&body).await.unwrap() {
        Resp::Status200_ExpressionEvaluatedSuccessfully(r) => {
            assert_eq!(
                match r.result {
                    types::Nullable::Present(o) => o.0,
                    types::Nullable::Null => serde_json::Value::Null,
                },
                serde_json::Value::Null
            );
        }
        other => panic!("expected 200 with null result for a missing reference, got {other:?}"),
    }
}

/// #1296 / Camunda 8.10 `referencedSecrets`: the trusted secret references
/// an evaluation surfaced — a literal `camunda.secrets.<name>` path used in
/// the expression itself, plus any reference carried by a
/// `SECRET_REFERENCE`-kind cluster variable the expression READ. References
/// appearing only in request-body variables or JSON-kind cluster variables
/// are untrusted and excluded.
#[tokio::test]
async fn expression_evaluation_reports_trusted_referenced_secrets() {
    use apis::expression::EvaluateExpressionResponse as Resp;

    let srv = server();
    // A JSON-kind cluster variable carrying a reference-shaped string is
    // NOT a trusted source.
    srv.cluster_variable_create(
        None,
        "plain_ref",
        super::json_to_value(&serde_json::json!("camunda.secrets.UNTRUSTED")),
        None,
        super::ClusterVariableMetadata::new(),
    )
    .await
    .expect("create plain_ref");
    // A SECRET_REFERENCE-kind cluster variable IS trusted when read.
    let mut req = models::CreateClusterVariableRequest {
        name: "token_ref".to_string(),
        value: types::Object(serde_json::json!("camunda.secrets.TOKEN")),
        metadata: None,
        kind: Some(models::ClusterVariableKindEnum::SecretReference),
    };
    assert!(matches!(
            srv.create_global_cluster_variable_impl(&req).await.unwrap(),
            apis::cluster_variable::CreateGlobalClusterVariableResponse::Status200_ClusterVariableCreated(_)
        ));
    req.name = "unused_ref".to_string();
    req.value = types::Object(serde_json::json!("camunda.secrets.UNUSED"));
    assert!(matches!(
            srv.create_global_cluster_variable_impl(&req).await.unwrap(),
            apis::cluster_variable::CreateGlobalClusterVariableResponse::Status200_ClusterVariableCreated(_)
        ));

    async fn eval(
        srv: &ServerImpl,
        expr: &str,
        variables: Option<types::Nullable<std::collections::HashMap<String, types::Object>>>,
    ) -> models::ExpressionEvaluationResult {
        let body = models::ExpressionEvaluationRequest {
            expression: expr.to_string(),
            tenant_id: None,
            scope_key: None,
            variables,
        };
        match srv.evaluate_expression_impl(&body).await.unwrap() {
            Resp::Status200_ExpressionEvaluatedSuccessfully(r) => r,
            other => panic!("expected 200 for '{expr}', got {other:?}"),
        }
    }
    let secret_names = |r: &models::ExpressionEvaluationResult| {
        let mut names: Vec<String> = r
            .referenced_secrets
            .iter()
            .map(|s| s.secret_name.clone())
            .collect();
        names.sort();
        names
    };

    // A literal `camunda.secrets.<name>` path in the expression is trusted.
    // The reference evaluates to its own text (Nano never resolves it).
    let r = eval(&srv, "=camunda.secrets.DIRECT", None).await;
    assert_eq!(secret_names(&r), vec!["DIRECT"]);
    assert_eq!(
        match r.result {
            types::Nullable::Present(o) => o.0,
            types::Nullable::Null => serde_json::Value::Null,
        },
        serde_json::json!("camunda.secrets.DIRECT"),
        "a trusted reference passes through as its own text, never resolved"
    );

    // Reading a SECRET_REFERENCE cluster variable surfaces its reference.
    let r = eval(&srv, "=token_ref", None).await;
    assert_eq!(secret_names(&r), vec!["TOKEN"]);
    assert_eq!(
        match r.result {
            types::Nullable::Present(o) => o.0,
            types::Nullable::Null => serde_json::Value::Null,
        },
        serde_json::json!("camunda.secrets.TOKEN"),
        "the cluster variable's reference text is returned verbatim"
    );

    // A JSON-kind cluster variable's reference-shaped value is untrusted,
    // and an unread SECRET_REFERENCE variable contributes nothing.
    let r = eval(&srv, "=plain_ref", None).await;
    assert!(
        r.referenced_secrets.is_empty(),
        "a JSON-kind variable is never a trusted source: {:?}",
        r.referenced_secrets
    );

    // A request-body variable's reference-shaped value is untrusted too.
    let r = eval(
        &srv,
        "=body_ref",
        vars(&[("body_ref", serde_json::json!("camunda.secrets.BODY"))]),
    )
    .await;
    assert!(
        r.referenced_secrets.is_empty(),
        "request-body variables are never a trusted source: {:?}",
        r.referenced_secrets
    );
}

/// #1296 review findings: provenance is STRUCTURAL (fail-closed) and
/// tenant-aware, derived from one immutable snapshot. These regressions pin
/// the defect class a purely syntactic scan got wrong: (a) a shadowed
/// binding, skipped branch, or short-circuited operand never surfaces a
/// reference; (b) a reference nested in a STRUCTURED SECRET_REFERENCE value
/// is surfaced by a direct member-path read; (c) the requested tenant's
/// overlay (not just globals) is applied and its kind drives provenance.
#[tokio::test]
async fn expression_evaluation_provenance_is_evaluation_driven_and_tenant_aware() {
    let srv = server();
    // A tenant overlay is only addressable with multi-tenancy enabled (#3207).
    enable_multi_tenancy(&srv).await;
    // A SECRET_REFERENCE global carrying a STRUCTURED value (reference text
    // nested in an object) — finding: provenance must survive projection.
    let mut cfg = models::CreateClusterVariableRequest {
        name: "cfg".to_string(),
        value: types::Object(serde_json::json!({"token": "camunda.secrets.NESTED"})),
        metadata: None,
        kind: Some(models::ClusterVariableKindEnum::SecretReference),
    };
    assert!(matches!(
            srv.create_global_cluster_variable_impl(&cfg).await.unwrap(),
            apis::cluster_variable::CreateGlobalClusterVariableResponse::Status200_ClusterVariableCreated(_)
        ));
    // A tenant-scoped SECRET_REFERENCE shadowing nothing globally.
    cfg.name = "tenant_ref".to_string();
    cfg.value = types::Object(serde_json::json!("camunda.secrets.ACME"));
    let tenant_path = models::CreateTenantClusterVariablePathParams {
        tenant_id: "acme".to_string(),
    };
    assert!(matches!(
            srv.create_tenant_cluster_variable_impl(&tenant_path, &cfg)
                .await
                .unwrap(),
            apis::cluster_variable::CreateTenantClusterVariableResponse::Status200_ClusterVariableCreated(_)
        ));

    async fn eval_t(
        srv: &ServerImpl,
        expr: &str,
        tenant_id: Option<&str>,
        variables: Option<types::Nullable<std::collections::HashMap<String, types::Object>>>,
    ) -> models::ExpressionEvaluationResult {
        use apis::expression::EvaluateExpressionResponse as Resp;
        let body = models::ExpressionEvaluationRequest {
            expression: expr.to_string(),
            tenant_id: tenant_id.map(str::to_string),
            scope_key: None,
            variables,
        };
        match srv.evaluate_expression_impl(&body).await.unwrap() {
            Resp::Status200_ExpressionEvaluatedSuccessfully(r) => r,
            other => panic!("expected 200 for '{expr}', got {other:?}"),
        }
    }
    let names = |r: &models::ExpressionEvaluationResult| {
        let mut n: Vec<String> = r
            .referenced_secrets
            .iter()
            .map(|s| s.secret_name.clone())
            .collect();
        n.sort();
        n
    };

    // (b) A member access into a structured SECRET_REFERENCE value surfaces
    // the nested reference.
    let r = eval_t(&srv, "=cfg.token", None, None).await;
    assert_eq!(names(&r), vec!["NESTED"]);

    // (a) Fail-closed (PR #1636 round-8): a conditional is never a
    // structural trusted-reference shape, so even the TAKEN branch's
    // literal is not reported — post-hoc attribution across control flow
    // is exactly the leak this guards (a condition on a trusted variable
    // can launder an untrusted branch value).
    let r = eval_t(
        &srv,
        "=if false then camunda.secrets.SKIPPED else camunda.secrets.TAKEN",
        None,
        None,
    )
    .await;
    assert!(
        names(&r).is_empty(),
        "a conditional reports nothing under fail-closed provenance: {:?}",
        r.referenced_secrets
    );
    // Short-circuited `or` never surfaces the right operand's reference.
    let r = eval_t(&srv, "=true or camunda.secrets.SKIPPED", None, None).await;
    assert!(names(&r).is_empty());

    // (a) A request-body variable SHADOWING a trusted cluster variable is
    // untrusted: the body value (not the cluster variable's) is returned,
    // and because the body binding is never a trusted carrier the shadowed
    // cluster variable's NESTED reference is NOT surfaced.
    let r = eval_t(
        &srv,
        "=cfg",
        None,
        vars(&[("cfg", serde_json::json!("camunda.secrets.BODY"))]),
    )
    .await;
    assert!(
        names(&r).is_empty(),
        "a body binding shadows the trusted cluster variable and is itself untrusted: {:?}",
        r.referenced_secrets
    );
    assert_eq!(
        match r.result {
            types::Nullable::Present(o) => o.0,
            types::Nullable::Null => serde_json::Value::Null,
        },
        serde_json::json!("camunda.secrets.BODY"),
        "the shadowing body value is returned, not the cluster variable's"
    );

    // (c) The requested tenant's overlay is applied: evaluating the
    // tenant-scoped variable under tenant `acme` surfaces its reference…
    let r = eval_t(&srv, "=tenant_ref", Some("acme"), None).await;
    assert_eq!(names(&r), vec!["ACME"]);
    // …but under another tenant (or none) the variable is invisible, so the
    // expression evaluates to null with no provenance.
    let r = eval_t(&srv, "=tenant_ref", None, None).await;
    assert!(names(&r).is_empty());
    assert_eq!(
        match r.result {
            types::Nullable::Present(o) => o.0,
            types::Nullable::Null => serde_json::Value::Null,
        },
        serde_json::Value::Null,
        "a tenant-scoped variable is invisible to other tenants"
    );
}

/// `next_stateless_key` must be strictly increasing and collision-free across
/// a burst issued within the same millisecond — the defect class the previous
/// `seq % 1_000` implementation reintroduced (keys wrapped and collided after
/// 1,000 calls per ms). Mint far more than 1,000 keys back-to-back and assert
/// every one is unique and greater than its predecessor.
#[test]
fn stateless_keys_are_strictly_increasing_and_unique() {
    let n = 10_000;
    let mut keys = Vec::with_capacity(n);
    for _ in 0..n {
        keys.push(next_stateless_key());
    }
    for pair in keys.windows(2) {
        assert!(
            pair[1] > pair[0],
            "stateless keys must strictly increase: {} !> {}",
            pair[1],
            pair[0]
        );
    }
    let unique: std::collections::HashSet<u64> = keys.iter().copied().collect();
    assert_eq!(
        unique.len(),
        n,
        "stateless keys must never collide within a run"
    );
}

/// Nano is single-tenant: a signal broadcast scoped to any tenant other
/// than `<default>` is rejected with a `400` instead of broadcasting
/// unscoped (signal start events create instances); an explicit
/// `<default>` is accepted.
#[tokio::test]
async fn signal_broadcast_rejects_a_non_default_tenant() {
    use apis::signal::BroadcastSignalResponse as Resp;
    let srv = server();
    let body = |tenant: &str| models::SignalBroadcastRequest {
        signal_name: "go".into(),
        variables: None,
        tenant_id: Some(tenant.to_string()),
    };
    match srv.broadcast_signal_impl(&body("tenant-a")).await.unwrap() {
        Resp::Status400_TheProvidedDataIsNotValid(p) => assert_eq!(p.status, 400),
        other => panic!("expected 400, got {other:?}"),
    }
    match srv.broadcast_signal_impl(&body("<default>")).await.unwrap() {
        Resp::Status200_TheSignalWasBroadcast(r) => assert_eq!(r.tenant_id, "<default>"),
        other => panic!("expected 200, got {other:?}"),
    }
}

/// A signal payload nested past the stored-depth bound is a definite
/// validation rejection, answered `400` before the fan-out starts (#2390
/// review): left to the fan-out, the first partition's refusal reads as an
/// ambiguous apply and the gateway answered `500 "Signal outcome unknown"`.
#[tokio::test]
async fn signal_broadcast_rejects_a_too_deep_payload_with_400() {
    use apis::signal::BroadcastSignalResponse as Resp;
    let srv = server();
    let body = |depth: usize| {
        let mut v = serde_json::json!(1);
        for _ in 1..depth {
            v = serde_json::json!([v]);
        }
        models::SignalBroadcastRequest {
            signal_name: "go".into(),
            variables: Some(std::collections::HashMap::from([(
                "v".to_string(),
                types::Object(v),
            )])),
            tenant_id: None,
        }
    };
    let max = nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH;
    match srv.broadcast_signal_impl(&body(max + 1)).await.unwrap() {
        Resp::Status400_TheProvidedDataIsNotValid(p) => assert_eq!(p.status, 400),
        other => panic!("expected 400, got {other:?}"),
    }
    match srv.broadcast_signal_impl(&body(max)).await.unwrap() {
        Resp::Status200_TheSignalWasBroadcast(_) => {}
        other => panic!("expected 200, got {other:?}"),
    }
}

/// #2609: the signal FAN-OUT itself (behind the gateway pre-check) reads a
/// partition's definite refusal as a rejection, not an unknown outcome:
/// the too-deep payload applied nowhere, so it answers `Rejected`, never
/// `Unknown` (the 500 "Signal outcome unknown").
#[tokio::test]
async fn signal_fanout_reports_a_definite_rejection_not_unknown() {
    let srv = server();
    let mut v = serde_json::json!(1);
    for _ in 0..nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH {
        v = serde_json::json!([v]);
    }
    let vars = serde_json::Map::from_iter([("v".to_string(), v)]);
    let outcome = srv
        .broadcast_signal_cluster("go".into(), Some(vars), None)
        .await;
    assert!(
        !outcome.indeterminate,
        "a definite refusal is not ambiguous"
    );
    match outcome.reply() {
        crate::SignalBroadcastReply::Rejected(_, detail) => assert!(!detail.is_empty()),
        other => panic!("expected Rejected, got {other:?}"),
    }
}

/// #2609: likewise for the message publish / correlate fan-out: a
/// deterministic refusal by the target partition is answered as a
/// rejection (400), not as an ambiguous failure.
#[tokio::test]
async fn message_fanout_reports_a_definite_rejection() {
    use apis::message::{CorrelateMessageResponse as C, PublishMessageResponse as P};
    let srv = server();
    let mut v = serde_json::json!(1);
    for _ in 0..nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH {
        v = serde_json::json!([v]);
    }
    let vars = serde_json::Map::from_iter([("v".to_string(), v.clone())]);
    let res = srv
        .correlate_message_cluster("m".into(), "k".into(), Some(vars), None, None)
        .await;
    assert!(
        matches!(res, Err(crate::CorrelateError::Rejected(400, _))),
        "expected a definite 400 rejection"
    );
    let publish: models::MessagePublicationRequest = serde_json::from_value(
        serde_json::json!({ "name": "m", "correlationKey": "k", "variables": { "v": v } }),
    )
    .unwrap();
    match srv.publish_message_impl(&publish).await.unwrap() {
        P::Status400_TheProvidedDataIsNotValid(p) => assert_eq!(p.status, 400),
        other => panic!("expected 400, got {other:?}"),
    }
    let correlate: models::MessageCorrelationRequest = serde_json::from_value(
        serde_json::json!({ "name": "m", "correlationKey": "k", "variables": { "v": v } }),
    )
    .unwrap();
    match srv.correlate_message_impl(&correlate).await.unwrap() {
        C::Status400_TheProvidedDataIsNotValid(p) => assert_eq!(p.status, 400),
        other => panic!("expected 400, got {other:?}"),
    }
}

/// #2614 review: failure variables nested past the stored-depth bound are
/// invalid input, answered `400` before routing — never the `500` the
/// direct / Raft / peer-forward error mappings would give the engine's
/// `ValueTooDeep` refusal. The key need not exist: validation comes first.
#[tokio::test]
async fn fail_job_rejects_too_deep_variables_with_400() {
    use apis::job::FailJobResponse as Resp;
    let srv = server();
    let mut v = serde_json::json!(1);
    for _ in 0..nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH {
        v = serde_json::json!([v]);
    }
    let body = Some(
        serde_json::from_value(serde_json::json!({ "retries": 1, "variables": { "v": v } }))
            .unwrap(),
    );
    match srv
        .fail_job_impl(
            &models::FailJobPathParams {
                job_key: "1".to_string(),
            },
            &body,
        )
        .await
        .unwrap()
    {
        Resp::Status400_TheProvidedDataIsNotValid(p) => assert_eq!(p.status, 400),
        other => panic!("expected 400, got {other:?}"),
    }
}

/// Nano is single-tenant: a conditional evaluation scoped to any tenant
/// other than `<default>` is rejected with a `400` instead of running an
/// unscoped evaluation that would create instances outside that tenant —
/// both keyed and unkeyed (#932).
#[tokio::test]
async fn conditional_evaluation_rejects_a_non_default_tenant() {
    use apis::conditional::EvaluateConditionalsResponse as Resp;
    let srv = server();
    let proc = ProcessBuilder::new("cond-tenant-proc")
        .conditional_start_event("start", "=true")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid process");
    let definition_key = deploy_and_await_definition(&srv, proc).await;
    for targeted in [false, true] {
        let body = models::ConditionalEvaluationInstruction {
            tenant_id: Some("tenant-a".to_string()),
            process_definition_key: targeted
                .then(|| models::ProcessDefinitionKey(definition_key.to_string())),
            variables: std::collections::HashMap::new(),
        };
        match srv.evaluate_conditionals_impl(&body).await.unwrap() {
            Resp::Status400_TheProvidedDataIsNotValid(p) => assert_eq!(p.status, 400),
            other => panic!("expected 400 (targeted={targeted}), got {other:?}"),
        }
    }
    // An explicit `<default>` tenant is the engine's own tenant: accepted.
    let body = models::ConditionalEvaluationInstruction {
        tenant_id: Some("<default>".to_string()),
        process_definition_key: None,
        variables: std::collections::HashMap::new(),
    };
    match srv.evaluate_conditionals_impl(&body).await.unwrap() {
        Resp::Status200_SuccessfullyEvaluatedRoot(r) => {
            assert_eq!(r.tenant_id, "<default>");
            assert_eq!(r.process_instances.len(), 1);
        }
        other => panic!("expected 200, got {other:?}"),
    }
}

/// A conditional evaluation creates instances, so it obeys the shared create
/// admission policy: with the drain-stall hard valve engaged it is shed with
/// a `503` and creates nothing (#932).
#[tokio::test]
async fn conditional_evaluation_is_shed_by_create_admission() {
    use apis::conditional::EvaluateConditionalsResponse as Resp;
    let srv = server();
    let proc = ProcessBuilder::new("cond-shed-proc")
        .conditional_start_event("start", "=true")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid process");
    deploy_and_await_definition(&srv, proc).await;
    srv.drain_guard().publish(true, true);
    let body = models::ConditionalEvaluationInstruction {
        tenant_id: None,
        process_definition_key: None,
        variables: std::collections::HashMap::new(),
    };
    match srv.evaluate_conditionals_impl(&body).await.unwrap() {
        Resp::Status503_TheServiceIsCurrentlyUnavailable(p) => {
            assert_eq!(p.status, 503);
        }
        other => panic!("expected 503 while halted, got {other:?}"),
    }
    // and once the valve releases, the same evaluation proceeds.
    srv.drain_guard().publish(false, false);
    match srv.evaluate_conditionals_impl(&body).await.unwrap() {
        Resp::Status200_SuccessfullyEvaluatedRoot(r) => {
            assert_eq!(r.process_instances.len(), 1);
        }
        other => panic!("expected 200 after release, got {other:?}"),
    }
}

/// A conditional evaluation with no targeted definition succeeds with a fresh
/// evaluation key, the resolved tenant, and an empty `processInstances` list
/// when nothing deployed has a root-level conditional start event.
#[tokio::test]
async fn conditional_evaluation_returns_empty_result() {
    use apis::conditional::EvaluateConditionalsResponse as Resp;
    let srv = server();
    let body = models::ConditionalEvaluationInstruction {
        tenant_id: None,
        process_definition_key: None,
        variables: [(
            "orderAmount".to_string(),
            types::Object(serde_json::json!(1000)),
        )]
        .into_iter()
        .collect(),
    };
    match srv.evaluate_conditionals_impl(&body).await.unwrap() {
        Resp::Status200_SuccessfullyEvaluatedRoot(r) => {
            assert_eq!(r.tenant_id, "<default>");
            assert!(r.process_instances.is_empty());
            assert!(
                r.conditional_evaluation_key.0.parse::<u64>().is_ok(),
                "evaluation key is a numeric key string"
            );
        }
        other => panic!("expected 200, got {other:?}"),
    }
}

/// A conditional evaluation targeting a `processDefinitionKey` that does not
/// resolve to a deployed definition maps to a `404`.
#[tokio::test]
async fn conditional_evaluation_unknown_definition_is_404() {
    use apis::conditional::EvaluateConditionalsResponse as Resp;
    let srv = server();
    // A well-formed but unknown key and a malformed (non-numeric) key both
    // return 404, but with distinct, non-misleading detail messages.
    let cases = [
        ("999999999", "No process definition with key 999999999."),
        (
            "not-a-key",
            "Process definition key 'not-a-key' is not a valid key.",
        ),
    ];
    for (bad, expected_detail) in cases {
        let body = models::ConditionalEvaluationInstruction {
            tenant_id: None,
            process_definition_key: Some(models::ProcessDefinitionKey(bad.to_string())),
            variables: std::collections::HashMap::new(),
        };
        match srv.evaluate_conditionals_impl(&body).await.unwrap() {
            Resp::Status404_TheProcessDefinitionWasNotFoundForTheGivenProcessDefinitionKey(p) => {
                assert_eq!(p.status, 404);
                assert_eq!(p.detail, expected_detail);
            }
            other => panic!("expected 404 for key '{bad}', got {other:?}"),
        }
    }
}

/// A conditional evaluation targeting a *deployed* process definition key
/// resolves it and succeeds (empty result — the definition has no root-level
/// conditional start event).
#[tokio::test]
async fn conditional_evaluation_known_definition_is_200() {
    use apis::conditional::EvaluateConditionalsResponse as Resp;
    let srv = server();
    let proc = ProcessBuilder::new("cond-proc")
        .start_event("start")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid process");
    let key = deploy_and_await_definition(&srv, proc).await;

    let body = models::ConditionalEvaluationInstruction {
        tenant_id: None,
        process_definition_key: Some(models::ProcessDefinitionKey(key.to_string())),
        variables: std::collections::HashMap::new(),
    };
    match srv.evaluate_conditionals_impl(&body).await.unwrap() {
        Resp::Status200_SuccessfullyEvaluatedRoot(r) => {
            assert_eq!(r.tenant_id, "<default>");
            assert!(r.process_instances.is_empty());
        }
        other => panic!("expected 200 for a deployed definition, got {other:?}"),
    }
}

/// Deploys `proc` locally and polls the (asynchronous) read-model
/// projection until its definition key is visible.
async fn deploy_and_await_definition(
    srv: &ServerImpl,
    proc: nanobpmn_engine_core::ProcessDefinition,
) -> u64 {
    let process_id = proc.id.clone();
    let mut names = std::collections::HashMap::new();
    names.insert(process_id.clone(), format!("{process_id}.bpmn"));
    srv.deploy_resources_locally(
        vec![proc],
        &names,
        Vec::new(),
        &std::collections::HashMap::new(),
        "<default>",
    )
    .await
    .expect("deploy process");
    for _ in 0..300 {
        if let Some(pd) = srv
            .store
            .process_definitions()
            .into_iter()
            .find(|pd| pd.process_id == process_id)
        {
            return pd.key;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("{process_id} definition is never projected");
}

/// A deployed process whose root-level conditional start event condition
/// is satisfied by the supplied variables is started by the evaluation
/// (#932): the created instance is reported in `processInstances`, and an
/// unsatisfied condition starts nothing.
#[tokio::test]
async fn conditional_evaluation_starts_a_satisfied_conditional_start_event() {
    use apis::conditional::EvaluateConditionalsResponse as Resp;
    let srv = server();
    let proc = ProcessBuilder::new("cond-start-proc")
        .conditional_start_event("start", "=orderAmount > 100")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid process");
    let definition_key = deploy_and_await_definition(&srv, proc).await;

    let evaluate = |amount: i64, targeted: bool| models::ConditionalEvaluationInstruction {
        tenant_id: None,
        process_definition_key: targeted
            .then(|| models::ProcessDefinitionKey(definition_key.to_string())),
        variables: [(
            "orderAmount".to_string(),
            types::Object(serde_json::json!(amount)),
        )]
        .into_iter()
        .collect(),
    };

    for targeted in [false, true] {
        match srv
            .evaluate_conditionals_impl(&evaluate(1000, targeted))
            .await
            .unwrap()
        {
            Resp::Status200_SuccessfullyEvaluatedRoot(r) => {
                assert_eq!(r.process_instances.len(), 1, "targeted={targeted}");
                let created = &r.process_instances[0];
                assert_eq!(created.process_definition_key.0, definition_key.to_string());
                assert!(created.process_instance_key.0.parse::<u64>().is_ok());
            }
            other => panic!("expected 200, got {other:?}"),
        }
        match srv
            .evaluate_conditionals_impl(&evaluate(50, targeted))
            .await
            .unwrap()
        {
            Resp::Status200_SuccessfullyEvaluatedRoot(r) => {
                assert!(r.process_instances.is_empty(), "targeted={targeted}");
            }
            other => panic!("expected 200, got {other:?}"),
        }
    }
}

/// #3208: Camunda 8.10 treats an expression WITHOUT a leading `=` as a static
/// literal — it evaluates to the expression text itself, never parsed as FEEL
/// (so FEEL-invalid text like `expressionVar-5di05p` is a 200, not a 400).
/// With a leading `=` the remainder is FEEL.
#[tokio::test]
async fn expression_evaluation_without_equals_is_a_static_literal() {
    let srv = server();
    for literal in ["expressionVar-5di05p", "1 + 1", "x", "this is not valid $$"] {
        assert_eq!(
            eval_ok(&srv, literal, vars(&[("x", serde_json::json!(7))])).await,
            serde_json::json!(literal),
            "a non-`=` expression is the literal string"
        );
    }
    // The FEEL form of the same inputs is evaluated.
    assert_eq!(eval_ok(&srv, "=1 + 1", None).await, serde_json::json!(2));
    assert_eq!(
        eval_ok(&srv, "=x", vars(&[("x", serde_json::json!(7))])).await,
        serde_json::json!(7)
    );
    // Leading whitespace before `=` still marks FEEL.
    assert_eq!(eval_ok(&srv, "  =1 + 1", None).await, serde_json::json!(2));
}

async fn enable_multi_tenancy(srv: &ServerImpl) {
    use nanobpmn_engine_core::identity::IdentityCommand;
    use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
    srv.apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
        authorizations_enabled: false,
        multi_tenancy_checks_enabled: true,
    }))
    .await
    .expect("policy applies");
}

fn assert_mt_disabled(p: &models::ProblemDetail) {
    assert_eq!(p.status, 400);
    assert!(
        p.detail.contains("multi-tenancy is disabled"),
        "detail must name the disabled multi-tenancy: {}",
        p.detail
    );
}

/// #3207: with multi-tenancy disabled, every tenant-scoped endpoint rejects a
/// non-default `tenantId` with the shared Camunda 8.10 wording.
#[tokio::test]
async fn non_default_tenant_is_rejected_when_multi_tenancy_is_disabled() {
    let srv = server();
    {
        use apis::expression::EvaluateExpressionResponse as Resp;
        let body = models::ExpressionEvaluationRequest {
            expression: "=1".into(),
            tenant_id: Some("tenant-a".into()),
            scope_key: None,
            variables: None,
        };
        match srv.evaluate_expression_impl(&body).await.unwrap() {
            Resp::Status400_TheProvidedDataIsNotValid(p) => assert_mt_disabled(&p),
            other => panic!("expected 400, got {other:?}"),
        }
    }
    {
        use apis::message::PublishMessageResponse as Resp;
        let body: models::MessagePublicationRequest = serde_json::from_value(
            serde_json::json!({"name": "m", "correlationKey": "k", "tenantId": "tenant-a"}),
        )
        .unwrap();
        match srv.publish_message_impl(&body).await.unwrap() {
            Resp::Status400_TheProvidedDataIsNotValid(p) => assert_mt_disabled(&p),
            other => panic!("expected 400, got {other:?}"),
        }
    }
    {
        use apis::signal::BroadcastSignalResponse as Resp;
        let body = models::SignalBroadcastRequest {
            signal_name: "go".into(),
            variables: None,
            tenant_id: Some("tenant-a".into()),
        };
        match srv.broadcast_signal_impl(&body).await.unwrap() {
            Resp::Status400_TheProvidedDataIsNotValid(p) => assert_mt_disabled(&p),
            other => panic!("expected 400, got {other:?}"),
        }
    }
    {
        use apis::conditional::EvaluateConditionalsResponse as Resp;
        let body = models::ConditionalEvaluationInstruction {
            tenant_id: Some("tenant-a".into()),
            process_definition_key: None,
            variables: std::collections::HashMap::new(),
        };
        match srv.evaluate_conditionals_impl(&body).await.unwrap() {
            Resp::Status400_TheProvidedDataIsNotValid(p) => assert_mt_disabled(&p),
            other => panic!("expected 400, got {other:?}"),
        }
    }
    {
        use apis::decision_definition::EvaluateDecisionResponse as Resp;
        let body: models::DecisionEvaluationInstruction = serde_json::from_value(
            serde_json::json!({"decisionDefinitionId": "d", "tenantId": "tenant-a"}),
        )
        .unwrap();
        match srv.evaluate_decision_impl(&body).await.unwrap() {
            Resp::Status400_TheProvidedDataIsNotValid(p) => assert_mt_disabled(&p),
            other => panic!("expected 400, got {other:?}"),
        }
    }
}

/// #3207: a multipart deployment naming a non-default `tenantId` is rejected
/// with the shared wording while multi-tenancy is disabled.
#[tokio::test]
async fn deployment_with_non_default_tenant_is_rejected_when_multi_tenancy_is_disabled() {
    use apis::resource::CreateDeploymentResponse as Resp;
    use axum::extract::FromRequest;
    let srv = server();
    let boundary = "nano3207";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"tenantId\"\r\n\r\ntenant-a\r\n\
         --{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"p.bpmn\"\r\n\
         Content-Type: application/xml\r\n\r\n<x/>\r\n--{boundary}--\r\n"
    );
    let req = axum::http::Request::builder()
        .method("POST")
        .header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(axum::body::Body::from(body))
        .unwrap();
    let multipart = axum::extract::Multipart::from_request(req, &())
        .await
        .unwrap();
    match srv.create_deployment_impl(multipart).await.unwrap() {
        Resp::Status400_TheProvidedDataIsNotValid(p) => assert_mt_disabled(&p),
        other => panic!("expected 400, got {other:?}"),
    }
}
