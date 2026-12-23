//! #3519 (ADR 0071 slice E): REST and Falcon give the same authorization
//! decision for the same operation, in every engine enforcement state:
//!
//! - **off**: the gateway checks every request against the file grants;
//! - **requested but not yet effective**: the same, so there is no window in
//!   which neither layer checks;
//! - **effective on every partition**: a command the engine authorizes passes
//!   the gateway and is decided by the engine grants; every other request
//!   (commands the engine does not check, reads, the Falcon upgrade, console
//!   and cluster-peer traffic) keeps the gateway check.
//!
//! Each state runs with an allowed caller (holding the file grant) and a
//! denied one (holding only `SYSTEM` `READ`, which admits the upgrade).

use std::net::IpAddr;
use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue, Method, header};
use nano_falcon_protocol::ClientFrame;
use nano_server_net::security::RequestParts;
use nano_server_net::security::WatchedFileFactory;
use nano_server_net::security::gate::{GateVerdict, RequestGate};
use nano_server_net::security::loopback::LoopbackProvider;

use crate::engine_enforcement::{Setting, Status};
use crate::security_gate::{GateInputs, SecurityGate, remote_auth_exempt};

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

const SYSTEM_READ: &str = "[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"SYSTEM\"\nresource-ids = [\"*\"]\npermissions = [\"READ\"]\n";

/// Every file grant the operations below need.
const ALL_OPERATIONS: &str = "[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"MESSAGE\"\npermissions = [\"CORRELATE\"]\n\
[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"PROCESS_INSTANCE\"\npermissions = [\"CANCEL_PROCESS_INSTANCE\", \"CREATE_PROCESS_INSTANCE\", \"READ\"]\n\
[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"JOB\"\npermissions = [\"WORK\"]\n\
[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"SIGNAL\"\npermissions = [\"CORRELATE\"]\n";

#[derive(Clone, Copy, Debug)]
enum Enforcement {
    Off,
    RequestedNotEffective,
    Effective,
}

fn status(state: Enforcement) -> Arc<Status> {
    let status = Arc::new(Status::default());
    match state {
        Enforcement::Off => {}
        Enforcement::RequestedNotEffective => {
            status.configure(Setting {
                desired: Some(true),
                strict: false,
            });
            // In force on every partition THIS node hosts, but not known for
            // the whole cluster: still not effective for commands.
            status.observe(true);
        }
        Enforcement::Effective => {
            status.configure(Setting {
                desired: Some(true),
                strict: false,
            });
            status.observe(true);
            status.observe_commands(true);
        }
    }
    status
}

fn gate(grants: &str, state: Enforcement) -> SecurityGate {
    let cfg = format!("[security.authorizations]\nenabled = true\n{SYSTEM_READ}{grants}");
    let gate = SecurityGate::build(
        &crate::config_file::parse(&cfg).expect("config parses"),
        &WatchedFileFactory::default(),
        GateInputs {
            api_token_env: Some(TOKEN.to_string()),
            loopback: LoopbackProvider::default(),
            exempt: remote_auth_exempt,
            cluster_secrets: None,
            cluster_header: "x-nano-cluster-secret",
        },
    )
    .expect("gate builds");
    gate.attach_engine_enforcement(status(state));
    gate
}

fn frame(json: serde_json::Value) -> ClientFrame {
    serde_json::from_value(json).expect("frame decodes")
}

/// One operation over both transports, and whether the engine authorizes it.
struct Operation {
    method: Method,
    path: &'static str,
    frame: ClientFrame,
    engine_checked: bool,
}

fn operations() -> Vec<Operation> {
    vec![
        Operation {
            method: Method::POST,
            path: "/v2/messages/publication",
            frame: frame(serde_json::json!({"type": "publishMessage", "corr": 1, "name": "m"})),
            engine_checked: true,
        },
        Operation {
            method: Method::POST,
            path: "/v2/process-instances/1/cancellation",
            frame: frame(
                serde_json::json!({"type": "cancelInstance", "corr": 1, "instanceKey": "1"}),
            ),
            engine_checked: true,
        },
        // Not checked by the engine with the caller: the gateway keeps it.
        Operation {
            method: Method::POST,
            path: "/v2/jobs/activation",
            frame: frame(serde_json::json!({
                "type": "activateJobs", "corr": 1, "jobType": "t", "withLease": false,
                "worker": "w", "maxJobs": 1
            })),
            engine_checked: false,
        },
        Operation {
            method: Method::POST,
            path: "/v2/signals/broadcast",
            frame: frame(
                serde_json::json!({"type": "broadcastSignal", "corr": 1, "signalName": "s"}),
            ),
            engine_checked: false,
        },
        // A read is never left to the engine command check.
        Operation {
            method: Method::GET,
            path: "/v2/process-instances/1",
            frame: frame(serde_json::json!({
                "type": "getByKey", "corr": 1, "kind": "processInstance", "key": 1
            })),
            engine_checked: false,
        },
    ]
}

fn bearer() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {TOKEN}")).expect("header"),
    );
    headers
}

#[test]
fn rest_and_falcon_decide_alike_in_every_enforcement_state() {
    let headers = bearer();
    let remote: IpAddr = [203, 0, 113, 7].into();
    for state in [
        Enforcement::Off,
        Enforcement::RequestedNotEffective,
        Enforcement::Effective,
    ] {
        for (grants, granted) in [(ALL_OPERATIONS, true), ("", false)] {
            let gate = gate(grants, state);
            // The Falcon upgrade is never skipped; SYSTEM/READ admits it.
            let up = RequestParts::new(&headers, Some(remote), "/falcon", None)
                .with_method(&Method::GET);
            let GateVerdict::Allow(principal) = gate.check(&Method::GET, &up) else {
                panic!("upgrade admitted ({state:?})");
            };
            for op in operations() {
                assert_eq!(
                    crate::security_mapping::rest_engine_checked(&op.method, op.path),
                    op.engine_checked,
                    "{} {}",
                    op.method,
                    op.path
                );
                assert_eq!(
                    crate::security_mapping::falcon_engine_checked(&op.frame),
                    op.engine_checked,
                    "{:?}",
                    op.frame
                );
                let engine_decides = op.engine_checked && matches!(state, Enforcement::Effective);
                let expected = granted || engine_decides;
                let req = RequestParts::new(&headers, Some(remote), op.path, None)
                    .with_method(&op.method);
                let rest = gate.check(&op.method, &req);
                let falcon = gate.authorize_frame(&principal, &op.frame);
                assert_eq!(
                    matches!(rest, GateVerdict::Allow(_)),
                    expected,
                    "REST {} {} ({state:?}, granted {granted}): {rest:?}",
                    op.method,
                    op.path
                );
                if !expected {
                    assert!(matches!(rest, GateVerdict::Forbidden(_)), "{rest:?}");
                }
                assert_eq!(
                    falcon, expected,
                    "Falcon {:?} ({state:?}, granted {granted})",
                    op.frame
                );
            }
        }
    }
}

/// The frames a client may send on the public `/falcon` socket
/// (`ClientFrame::is_public`, #3519 review): only instance creation is left to
/// the engine; job completion, failure and errors (whose result mapping loses
/// the engine's forbidden status) and the job subscription and credits keep
/// the file-grant check in every enforcement state.
#[test]
fn public_falcon_frames_delegate_only_engine_checked_commands() {
    let headers = bearer();
    let remote: IpAddr = [203, 0, 113, 7].into();
    let cases = [
        (
            frame(
                serde_json::json!({"type": "createInstance", "corr": 1, "processDefinitionId": "p"}),
            ),
            true,
        ),
        (
            frame(serde_json::json!({"type": "completeJob", "corr": 1, "jobKey": "1"})),
            false,
        ),
        (
            frame(serde_json::json!({"type": "failJob", "corr": 1, "jobKey": "1"})),
            false,
        ),
        (
            frame(
                serde_json::json!({"type": "throwError", "corr": 1, "jobKey": "1", "errorCode": "e"}),
            ),
            false,
        ),
        (
            frame(serde_json::json!({"type": "subscribe", "jobType": "t"})),
            false,
        ),
        (
            frame(serde_json::json!({"type": "jobCredits", "jobType": "t", "n": 1})),
            false,
        ),
    ];
    for state in [
        Enforcement::Off,
        Enforcement::RequestedNotEffective,
        Enforcement::Effective,
    ] {
        for (grants, granted) in [(ALL_OPERATIONS, true), ("", false)] {
            let gate = gate(grants, state);
            let up = RequestParts::new(&headers, Some(remote), "/falcon", None)
                .with_method(&Method::GET);
            let GateVerdict::Allow(principal) = gate.check(&Method::GET, &up) else {
                panic!("upgrade admitted ({state:?})");
            };
            for (f, engine_checked) in &cases {
                assert!(f.is_public(), "{f:?}");
                assert_eq!(
                    crate::security_mapping::falcon_engine_checked(f),
                    *engine_checked,
                    "{f:?}"
                );
                let expected =
                    granted || (*engine_checked && matches!(state, Enforcement::Effective));
                assert_eq!(
                    gate.authorize_frame(&principal, f),
                    expected,
                    "{f:?} ({state:?}, granted {granted})"
                );
            }
        }
    }
}

/// The upgrade, console and cluster-peer checks are never skipped, even with
/// enforcement effective.
#[test]
fn non_command_checks_are_never_skipped() {
    let headers = bearer();
    let remote: IpAddr = [203, 0, 113, 7].into();
    let cfg = "[security.authorizations]\nenabled = true\n";
    let gate = SecurityGate::build(
        &crate::config_file::parse(cfg).expect("config parses"),
        &WatchedFileFactory::default(),
        GateInputs {
            api_token_env: Some(TOKEN.to_string()),
            loopback: LoopbackProvider::default(),
            exempt: remote_auth_exempt,
            cluster_secrets: None,
            cluster_header: "x-nano-cluster-secret",
        },
    )
    .expect("gate builds");
    gate.attach_engine_enforcement(status(Enforcement::Effective));
    for (method, path) in [
        (Method::GET, "/falcon"),
        (Method::GET, "/console/api/projects"),
        (Method::POST, "/console/api/projects"),
        (Method::POST, "/cluster"),
        (Method::POST, "/v2/process-instances/search"),
        (Method::POST, "/v2/jobs/activation"),
    ] {
        let req = RequestParts::new(&headers, Some(remote), path, None).with_method(&method);
        let verdict = gate.check(&method, &req);
        assert!(
            matches!(verdict, GateVerdict::Forbidden(_)),
            "{method} {path}: {verdict:?}"
        );
    }
}

/// Unattached (no status) behaves as never effective: fail closed.
#[test]
fn an_unattached_gate_keeps_every_command_check() {
    let headers = bearer();
    let remote: IpAddr = [203, 0, 113, 7].into();
    let cfg = format!("[security.authorizations]\nenabled = true\n{SYSTEM_READ}");
    let gate = SecurityGate::build(
        &crate::config_file::parse(&cfg).expect("config parses"),
        &WatchedFileFactory::default(),
        GateInputs {
            api_token_env: Some(TOKEN.to_string()),
            loopback: LoopbackProvider::default(),
            exempt: remote_auth_exempt,
            cluster_secrets: None,
            cluster_header: "x-nano-cluster-secret",
        },
    )
    .expect("gate builds");
    let req = RequestParts::new(&headers, Some(remote), "/v2/messages/publication", None)
        .with_method(&Method::POST);
    assert!(matches!(
        gate.check(&Method::POST, &req),
        GateVerdict::Forbidden(_)
    ));
}

/// The engine side of the effective state on a single node: the node latches
/// `commands_effective` only once the policy is in force on every partition,
/// and then the engine grants decide (an ungranted caller is refused there).
#[tokio::test]
async fn effective_enforcement_is_decided_by_the_engine_grants() {
    use nano_server_storage::caller_scope;
    use nanobpm_gateway_rest::models;
    use nanobpmn_engine_core::CallerClaims;
    use nanobpmn_engine_core::identity::{
        AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
        ResourceMatcher,
    };

    use crate::ServerImpl;

    let server = ServerImpl::default();
    assert!(!Box::pin(server.refresh_engine_enforcement_effective()).await);
    assert!(!server.engine_enforcement.commands_effective());
    for (user, resource_type, permissions) in [
        (
            "root",
            AuthorizationResourceType::Authorization,
            AuthorizationResourceType::Authorization
                .supported()
                .to_vec(),
        ),
        (
            "alice",
            AuthorizationResourceType::Message,
            vec![PermissionType::Create],
        ),
    ] {
        Box::pin(
            server.apply_identity_command(IdentityCommand::CreateAuthorization(
                AuthorizationSpec {
                    owner_type: OwnerType::User,
                    owner_id: user.into(),
                    resource_type,
                    resource: ResourceMatcher::Any,
                    permissions: permissions.into_iter().collect(),
                },
            )),
        )
        .await
        .expect("grant applies");
    }
    assert!(
        Box::pin(server.reconcile_engine_enforcement_once(true))
            .await
            .is_ok()
    );
    assert!(Box::pin(server.refresh_engine_enforcement_effective()).await);
    assert!(
        server.engine_enforcement.commands_effective(),
        "a single node hosts every partition"
    );
    let publish = |user: &'static str| {
        let body = models::MessagePublicationRequest::new("go".to_string());
        let server = server.clone();
        async move {
            caller_scope::scope(
                Some(CallerClaims::user(user)),
                Box::pin(async move { server.publish_message_impl(&body).await }),
            )
            .await
        }
    };
    assert!(publish("alice").await.is_ok(), "granted in the engine");
    let refused = publish("bob").await;
    assert!(
        format!("{refused:?}").contains("403"),
        "refused by the engine: {refused:?}"
    );
}
