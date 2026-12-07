//! OIDC provider over the real gateway (epic #2533 phase 3).
//!
//! An in-process mock IdP ([`support::mock_idp`]) serves discovery, JWKS and
//! a client-credentials `/token` endpoint; the gateway under test is the real
//! binary, configured with `[[security.oidc]]` issuers pointing at it.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests)"
)]

#[allow(
    unused_imports,
    reason = "support re-exports helpers this harness does not use"
)]
mod support;

use serde_json::json;
use support::mock_idp::{MockIdp, SigningKey, now};
use support::security_parity::{Expected, Gateway, RequestCredentials, ServerCfg, assert_decision};

const AUD: &str = "nano-api";

fn cfg(toml: String) -> ServerCfg {
    ServerCfg {
        env: vec![],
        config_toml: Some(toml),
    }
}

fn bearer(t: &str) -> RequestCredentials {
    RequestCredentials::remote(Some(&format!("Bearer {t}")))
}

#[test]
fn oidc_decisions_match_over_rest_and_falcon() {
    let idp = MockIdp::start(AUD, &[]);
    let gw = Gateway::boot(&cfg(format!(
        "[security]\nproviders = [\"loopback\", \"oidc\"]\n{}",
        idp.oidc_toml("idp", "")
    )));

    // Valid.
    let ok = idp.mint(&idp.claims_for("orders-worker"));
    assert_decision(&gw, &bearer(&ok), Expected::Allow);

    // Expired (beyond the leeway).
    let mut c = idp.claims_for("orders-worker");
    c["exp"] = json!(now() - 3600);
    assert_decision(&gw, &bearer(&idp.mint(&c)), Expected::Unauthorized);

    // Wrong audience.
    let mut c = idp.claims_for("orders-worker");
    c["aud"] = json!("another-api");
    assert_decision(&gw, &bearer(&idp.mint(&c)), Expected::Unauthorized);

    // Unknown kid, still unknown after the one refetch.
    let hits = idp.jwks_hits();
    let rogue = SigningKey::generate("rogue-kid");
    let t = rogue.sign(&idp.claims_for("orders-worker"));
    assert_decision(&gw, &bearer(&t), Expected::Unauthorized);
    assert_eq!(
        idp.jwks_hits(),
        hits + 1,
        "one rate-limited refetch across REST + Falcon"
    );

    // Not a JWT / unconfigured issuer: nobody recognises it -> 401.
    assert_decision(&gw, &bearer("opaque-token"), Expected::Unauthorized);
    let other = MockIdp::start(AUD, &[]);
    assert_decision(
        &gw,
        &bearer(&other.mint(&other.claims_for("x"))),
        Expected::Unauthorized,
    );
    assert_decision(
        &gw,
        &RequestCredentials::remote(None),
        Expected::Unauthorized,
    );
}

#[test]
fn two_issuers_are_each_trusted_with_their_own_mapping() {
    let a = MockIdp::start(AUD, &[]);
    let b = MockIdp::start(AUD, &[]);
    let gw = Gateway::boot(&cfg(format!(
        "[security]\nproviders = [\"oidc\"]\n{}{}",
        a.oidc_toml("a", ""),
        b.oidc_toml(
            "b",
            "username-claim = \"preferred_username\"\nprefer-username-claim = true\ngroups-claim = \"groups\""
        )
    )));
    assert_decision(
        &gw,
        &bearer(&a.mint(&a.claims_for("svc-a"))),
        Expected::Allow,
    );
    let mut user = b.claims_for("console");
    user["preferred_username"] = json!("demo");
    user["groups"] = json!(["ops"]);
    assert_decision(&gw, &bearer(&b.mint(&user)), Expected::Allow);
    // A token claiming issuer A but signed by B's key.
    let mut forged = a.claims_for("svc-a");
    forged["iss"] = json!(a.issuer());
    assert_decision(&gw, &bearer(&b.mint(&forged)), Expected::Unauthorized);
}

fn bpmn(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="200" y="100" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="200" y="118" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// What a Camunda SDK with `CAMUNDA_AUTH_STRATEGY=OAUTH` does: client
/// credentials at the IdP, then the bearer on every REST call.
#[tokio::test(flavor = "multi_thread")]
async fn oauth_client_credentials_drive_the_rest_api() {
    let idp = MockIdp::start(AUD, &[("orders-worker", "s3cret")]);
    let toml = format!(
        "[security]\nproviders = [\"oidc\"]\n{}",
        idp.oidc_toml("idp", "")
    );
    // `block_in_place`, not `spawn_blocking`: on Linux the gateway's
    // `PR_SET_PDEATHSIG` tracks the spawning *thread*, so it must be this
    // test's own thread (alive until teardown), never a pooled blocking
    // thread that Tokio may retire mid-test.
    let gw = tokio::task::block_in_place(|| Gateway::boot(&cfg(toml)));
    let http = nano_tls::reqwest_client_builder()
        .no_proxy()
        .build()
        .unwrap();
    let base = format!("http://127.0.0.1:{}", gw.port);

    assert_eq!(
        idp.client_credentials(&http, "orders-worker", "wrong")
            .await,
        Err(axum::http::StatusCode::UNAUTHORIZED)
    );
    let token = idp
        .client_credentials(&http, "orders-worker", "s3cret")
        .await
        .unwrap();

    // Without credentials the API is closed (no loopback provider).
    let r = http
        .get(format!("{base}/v2/topology"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    let r = http
        .get(format!("{base}/v2/topology"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "topology");

    let form = reqwest::multipart::Form::new().part(
        "resources",
        reqwest::multipart::Part::bytes(bpmn("oidc-e2e").into_bytes())
            .file_name("oidc-e2e.bpmn")
            .mime_str("application/xml")
            .unwrap(),
    );
    let r = http
        .post(format!("{base}/v2/deployments"))
        .bearer_auth(&token)
        .multipart(form)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "deploy: {}", r.text().await.unwrap());

    let r = http
        .post(format!("{base}/v2/process-instances"))
        .bearer_auth(&token)
        .json(&json!({"processDefinitionId": "oidc-e2e"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r.status(),
        200,
        "create instance: {}",
        r.text().await.unwrap()
    );

    // A token from an issuer the gateway does not trust.
    let stranger = MockIdp::start(AUD, &[("orders-worker", "s3cret")]);
    let foreign = stranger
        .client_credentials(&http, "orders-worker", "s3cret")
        .await
        .unwrap();
    let r = http
        .get(format!("{base}/v2/topology"))
        .bearer_auth(&foreign)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401, "unconfigured issuer");

    tokio::task::block_in_place(move || drop(gw));
}

/// Client ids, secrets and audiences with form-reserved characters must
/// round-trip through the token request intact (they are form-encoded).
#[tokio::test(flavor = "multi_thread")]
async fn client_credentials_form_encode_reserved_characters() {
    let idp = MockIdp::start("aud+x&y=z", &[("id+a&b=c", "s3c+r&e=t %")]);
    let http = nano_tls::reqwest_client_builder()
        .no_proxy()
        .build()
        .unwrap();
    assert!(
        idp.client_credentials(&http, "id+a&b=c", "s3c+r&e=t %")
            .await
            .is_ok()
    );
    assert_eq!(
        idp.client_credentials(&http, "id+a&b=c", "s3c r&e=t %")
            .await,
        Err(axum::http::StatusCode::UNAUTHORIZED)
    );
}
