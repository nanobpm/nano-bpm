//! Server/wasm conformance cross-validation (#1936).
//!
//! The in-browser `TestEngine` (`engine-wasm`) and this gateway are two
//! surfaces over the same engine. Where a surface is *derived* from a shared
//! layer (the `nanobpmn-search` pipeline, #1883) it cannot drift; everything the
//! wasm facade still maps by hand can. This suite is the drift-lock for those
//! hand-written seams: every scenario in `server/conformance/scenarios.json` is
//! run through
//!
//! * (a) the server's real generated REST router (`nanobpm_gateway_rest`), fed
//!   the spec-shaped request exactly as a client sends it, and
//! * (b) the `TestEngine` method that surfaces the same operation,
//!
//! and the two answers are compared step by step: success vs rejection, the
//! rejection's HTTP status and ProblemDetail `title`, and — for `"compare":
//! "body"` steps — the response body field by field after normalising volatile
//! values (keys, timestamps, lease tokens).
//!
//! Derived, not hand-kept:
//!
//! * the HTTP method and path of each operation are read from the vendored spec
//!   (`spec/*.yaml`) by `operationId`;
//! * the set of operations that MUST be covered is read from
//!   `engine-wasm/src/surface_parity.rs` — every `Surfaced` JS method there needs
//!   a scenario step ([`every_surfaced_wasm_method_has_a_conformance_scenario`]),
//!   so a newly surfaced command cannot land untested.
//!
//! Known drift is recorded in `conformance/known-gaps.json` / [`UNCOVERED_SURFACED_METHODS`],
//! each entry linked to the issue that removes it. Both lists may only shrink:
//! a listed gap that starts conforming fails the suite until it is deleted.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use axum::body::Body;
use axum::http::{Method, Request};
use nanobpmn_engine_wasm::{
    HOST_REJECTION_PREFIX, POSITIONAL_JOB_ALIASES, POSITIONAL_JOB_HIDDEN, TestEngine,
};
use serde_json::{Value as J, json};
use tower::ServiceExt;

use super::ServerImpl;

const CONFORMANCE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/conformance");
const SPEC_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../spec");
const SURFACE_PARITY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../engine-wasm/src/surface_parity.rs"
);

/// Drift between the two surfaces that is known and tracked, read from
/// `conformance/known-gaps.json`: keyed `<scenario>/<step>`, each entry carries
/// the issue whose fix removes it and the step's EXACT expected differences.
/// The step must reproduce that baseline: a new difference (a regression
/// hiding behind the gap) and a vanished one (a fix that must shrink the
/// baseline) both fail the suite. The set of gaps may only shrink; re-record
/// the baselines of the listed gaps with `UPDATE_CONFORMANCE_GAPS=1`.
const KNOWN_GAPS_FILE: &str = "known-gaps.json";

#[derive(serde::Deserialize, serde::Serialize)]
struct KnownGap {
    issue: String,
    diffs: Vec<String>,
}

fn known_gaps() -> BTreeMap<String, KnownGap> {
    let src = std::fs::read_to_string(format!("{CONFORMANCE_DIR}/{KNOWN_GAPS_FILE}"))
        .expect("read conformance/known-gaps.json");
    serde_json::from_str(&src).expect("parse conformance/known-gaps.json")
}

/// `Surfaced` `TestEngine` methods with no scenario yet, each linked to the
/// issue that adds one. May only shrink.
const UNCOVERED_SURFACED_METHODS: &[(&str, &str)] = &[];

/// `Surfaced` `TestEngine` methods with no REST counterpart at all, so they
/// cannot be cross-validated and are exempt from the coverage guard:
///
/// * `advanceTime` / `tickNow` drive the facade's virtual clock, which the
///   server (wall clock) does not expose;
/// * `completeAgentInstance` is the legacy embedded per-agent completion
///   extension (`Command::CompleteAgentInstance`), not part of the Camunda REST
///   contract — the spec has no operation for it (agents complete with their
///   process instance).
const WASM_ONLY_METHODS: &[&str] = &["advanceTime", "tickNow", "completeAgentInstance"];

/// The `TestEngine` methods that surface each REST operation the scenarios
/// use. The first is the default; a step whose operation several methods
/// surface names the one it drives with `"js"` (e.g. `createDeployment` through
/// `deployForm`), which must be listed here. The guard below requires every
/// `Surfaced` method to be driven by some step or listed in
/// [`UNCOVERED_SURFACED_METHODS`].
const OP_TO_JS_METHOD: &[(&str, &[&str])] = &[
    (
        "createDeployment",
        &["deploy", "deployDecision", "deployForm", "deployResource"],
    ),
    ("createProcessInstance", &["createInstance"]),
    ("activateJobs", &["activateJobs"]),
    ("completeJob", &["completeJob"]),
    ("failJob", &["failJob"]),
    ("throwJobError", &["throwError"]),
    ("updateJob", &["updateRetries", "updateTimeout"]),
    ("correlateMessage", &["correlateMessage"]),
    ("broadcastSignal", &["broadcastSignal"]),
    ("createElementInstanceVariables", &["setVariables"]),
    ("cancelProcessInstance", &["cancelInstance"]),
    ("assignUserTask", &["assignUserTask"]),
    ("unassignUserTask", &["unassignUserTask"]),
    ("updateUserTask", &["updateUserTask"]),
    ("completeUserTask", &["completeUserTask"]),
    ("searchProcessInstances", &["searchProcessInstances"]),
    ("searchUserTasks", &["searchUserTasks"]),
    ("searchVariables", &["searchVariables"]),
    ("searchIncidents", &["searchIncidents"]),
    ("getFormByKey", &["getFormByKey"]),
    ("getResource", &["getResourceByKey"]),
    ("evaluateDecision", &["evaluateDecision"]),
    ("resolveIncident", &["resolveIncident"]),
    ("modifyProcessInstance", &["modify"]),
    ("migrateProcessInstance", &["migrate"]),
    ("createAgentInstance", &["createAgentInstance"]),
    ("getAgentInstance", &["getAgentInstance"]),
    ("updateAgentInstance", &["updateAgentInstance"]),
    ("searchAgentInstances", &["searchAgentInstances"]),
    (
        "searchAgentInstanceHistory",
        &["searchAgentInstanceHistory"],
    ),
    // #2702: identity management, served by the facade's REST gateway only.
    ("createUser", &["handle"]),
    ("getUser", &["handle"]),
    ("updateUser", &["handle"]),
    ("deleteUser", &["handle"]),
    ("searchUsers", &["handle"]),
    ("createGroup", &["handle"]),
    ("getGroup", &["handle"]),
    ("searchGroups", &["handle"]),
    ("assignUserToGroup", &["handle"]),
    ("unassignUserFromGroup", &["handle"]),
    ("searchUsersForGroup", &["handle"]),
    ("searchRolesForGroup", &["handle"]),
    ("createRole", &["handle"]),
    ("getRole", &["handle"]),
    ("deleteRole", &["handle"]),
    ("searchRoles", &["handle"]),
    ("assignRoleToGroup", &["handle"]),
    ("createTenant", &["handle"]),
    ("getTenant", &["handle"]),
    ("searchTenants", &["handle"]),
    ("assignUserToTenant", &["handle"]),
    ("createMappingRule", &["handle"]),
    ("getMappingRule", &["handle"]),
    ("searchMappingRule", &["handle"]),
    ("createAuthorization", &["handle"]),
    ("getAuthorization", &["handle"]),
    ("searchAuthorizations", &["handle"]),
    ("deleteAuthorization", &["handle"]),
];

/// The `TestEngine` method a step drives: its `"js"` override, which must be
/// one [`OP_TO_JS_METHOD`] lists for the operation, else the default.
fn js_method(step: &Step) -> &'static str {
    let methods = OP_TO_JS_METHOD
        .iter()
        .find(|(op, _)| *op == step.op)
        .map(|(_, m)| *m)
        .unwrap_or_else(|| panic!("OP_TO_JS_METHOD has no entry for `{}`", step.op));
    match &step.js {
        None => methods[0],
        Some(js) => methods
            .iter()
            .copied()
            .find(|m| m == js)
            .unwrap_or_else(|| {
                panic!(
                    "step `{}`: `{js}` is not a TestEngine method for `{}` ({methods:?})",
                    step.id, step.op
                )
            }),
    }
}

// ---------------------------------------------------------------- fixtures --

#[derive(Debug, Clone)]
struct Step {
    id: String,
    op: String,
    params: BTreeMap<String, String>,
    body: Option<J>,
    resources: Vec<String>,
    capture: BTreeMap<String, Vec<String>>,
    compare_body: bool,
    js: Option<String>,
}

#[derive(Debug, Clone)]
struct Scenario {
    name: String,
    steps: Vec<Step>,
}

fn scenarios() -> Vec<Scenario> {
    let src = std::fs::read_to_string(format!("{CONFORMANCE_DIR}/scenarios.json"))
        .expect("read conformance/scenarios.json");
    let doc: J = serde_json::from_str(&src).expect("scenarios.json parses");
    let str_of = |v: &J, what: &str| -> String {
        v.as_str()
            .unwrap_or_else(|| panic!("{what} must be a string"))
            .to_string()
    };
    doc["scenarios"]
        .as_array()
        .expect("`scenarios` array")
        .iter()
        .map(|s| Scenario {
            name: str_of(&s["name"], "scenario name"),
            steps: s["steps"]
                .as_array()
                .expect("`steps` array")
                .iter()
                .map(|st| {
                    let compare = str_of(&st["compare"], "compare");
                    assert!(
                        compare == "body" || compare == "status",
                        "compare must be body|status, got {compare}"
                    );
                    Step {
                        id: str_of(&st["id"], "step id"),
                        op: str_of(&st["op"], "op"),
                        params: st["params"]
                            .as_object()
                            .map(|m| {
                                m.iter()
                                    .map(|(k, v)| (k.clone(), str_of(v, "param")))
                                    .collect()
                            })
                            .unwrap_or_default(),
                        body: st.get("body").cloned(),
                        resources: st["resources"]
                            .as_array()
                            .map(|a| a.iter().map(|r| str_of(r, "resource")).collect())
                            .unwrap_or_default(),
                        capture: st["capture"]
                            .as_object()
                            .map(|m| {
                                m.iter()
                                    .map(|(k, v)| {
                                        let ptrs = v
                                            .as_array()
                                            .expect("capture pointers array")
                                            .iter()
                                            .map(|p| str_of(p, "pointer"))
                                            .collect();
                                        (k.clone(), ptrs)
                                    })
                                    .collect()
                            })
                            .unwrap_or_default(),
                        compare_body: compare == "body",
                        js: st.get("js").map(|v| str_of(v, "js")),
                    }
                })
                .collect(),
        })
        .collect()
}

fn resource(name: &str) -> String {
    std::fs::read_to_string(format!("{CONFORMANCE_DIR}/{name}"))
        .unwrap_or_else(|e| panic!("read conformance/{name}: {e}"))
}

/// `operationId` → (HTTP method, `/v2` path template), from the vendored spec.
fn spec_operations() -> BTreeMap<String, (Method, String)> {
    let mut ops = BTreeMap::new();
    for entry in std::fs::read_dir(SPEC_DIR).expect("spec dir") {
        let path = entry.expect("spec entry").path();
        if path.extension().is_none_or(|x| x != "yaml") {
            continue;
        }
        let doc: serde_yaml::Value =
            serde_yaml::from_str(&std::fs::read_to_string(&path).expect("spec file"))
                .expect("spec parses");
        let Some(paths) = doc["paths"].as_mapping() else {
            continue;
        };
        for (p, item) in paths {
            let (Some(p), Some(item)) = (p.as_str(), item.as_mapping()) else {
                continue;
            };
            for (m, op) in item {
                let (Some(m), Some(id)) = (m.as_str(), op["operationId"].as_str()) else {
                    continue;
                };
                let method = Method::from_bytes(m.to_ascii_uppercase().as_bytes())
                    .expect("spec HTTP method");
                ops.insert(id.to_string(), (method, format!("/v2{p}")));
            }
        }
    }
    ops
}

/// The spec path of a step's operation with its path parameters filled.
fn fill_path(template: &str, step: &Step, vars: &BTreeMap<String, String>) -> String {
    let mut path = template.to_string();
    for (name, value) in &step.params {
        let value = substitute(&J::String(value.clone()), vars);
        path = path.replace(
            &format!("{{{name}}}"),
            value.as_str().expect("param is a string"),
        );
    }
    assert!(
        !path.contains('{'),
        "step `{}`: unfilled path parameter in {path}",
        step.id
    );
    path
}

/// [`spec_operations`], read once (the `handle()` adapter resolves every
/// step's route through it).
fn spec_operations_cached() -> &'static BTreeMap<String, (Method, String)> {
    static OPS: std::sync::OnceLock<BTreeMap<String, (Method, String)>> =
        std::sync::OnceLock::new();
    OPS.get_or_init(spec_operations)
}

/// A step the facade serves only through its REST gateway, `handle()` (the
/// identity operations, #2702): the same spec-shaped request the server gets.
fn wasm_handle(eng: &mut TestEngine, step: &Step, vars: &BTreeMap<String, String>) -> Outcome {
    let (method, template) = spec_operations_cached()
        .get(&step.op)
        .unwrap_or_else(|| panic!("spec has no operationId `{}`", step.op))
        .clone();
    let path = fill_path(&template, step, vars);
    let body = step
        .body
        .as_ref()
        .map(|b| substitute(b, vars).to_string())
        .unwrap_or_default();
    let res: J = serde_json::from_str(&eng.handle(
        method.as_str(),
        &path,
        r#"{"content-type":"application/json"}"#,
        &body,
    ))
    .expect("handle() answers JSON");
    let status = res["status"].as_u64().and_then(|s| u16::try_from(s).ok());
    let text = res["body"].as_str().unwrap_or_default();
    let json: J = if text.is_empty() {
        J::Null
    } else {
        serde_json::from_str(text).unwrap_or_else(|_| J::String(text.to_string()))
    };
    match status {
        Some(s) if (200..300).contains(&s) => Outcome::Accepted(json),
        _ => Outcome::Rejected {
            status,
            title: json["title"].as_str().map(str::to_string),
        },
    }
}

// ---------------------------------------------------------------- outcomes --

/// One surface's answer to a step.
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Accepted(J),
    Rejected {
        status: Option<u16>,
        title: Option<String>,
    },
}

/// Replace a whole-string `${name}` with the captured value (recursively).
fn substitute(v: &J, vars: &BTreeMap<String, String>) -> J {
    match v {
        J::String(s) => match s.strip_prefix("${").and_then(|r| r.strip_suffix('}')) {
            Some(name) => J::String(vars.get(name).cloned().unwrap_or_else(|| s.clone())),
            None => v.clone(),
        },
        J::Array(a) => J::Array(a.iter().map(|x| substitute(x, vars)).collect()),
        J::Object(o) => J::Object(
            o.iter()
                .map(|(k, x)| (k.clone(), substitute(x, vars)))
                .collect(),
        ),
        _ => v.clone(),
    }
}

fn capture(out: &Outcome, step: &Step, vars: &mut BTreeMap<String, String>, side: &str) {
    let Outcome::Accepted(body) = out else {
        return;
    };
    for (name, pointers) in &step.capture {
        let found = pointers
            .iter()
            .filter_map(|p| body.pointer(p))
            .find_map(|v| match v {
                J::String(s) => Some(s.clone()),
                J::Number(n) => Some(n.to_string()),
                _ => None,
            });
        match found {
            Some(v) => {
                vars.insert(name.clone(), v);
            }
            None => panic!(
                "{side}: step `{}` succeeded but capture `{name}` resolved none of {pointers:?} \
                 in {body}",
                step.id
            ),
        }
    }
}

// ------------------------------------------------------------ server side --

/// The native REST surface as production serves it (#2158): the generated
/// router wrapped in [`crate::error_parity::layer`], the same wiring point
/// `main` uses, so every rejection the harness compares is the normalized
/// problem detail a client actually receives — never the bare extractor text.
fn served_router(server: &ServerImpl) -> axum::Router {
    crate::error_parity::layer(nanobpm_gateway_rest::server::new::<
        ServerImpl,
        ServerImpl,
        (),
        crate::RestCaller,
    >(server.clone()))
}

struct ServerSide {
    server: ServerImpl,
    ops: BTreeMap<String, (Method, String)>,
    fences: u32,
}

impl ServerSide {
    async fn send(&self, method: Method, path: &str, content_type: &str, body: Body) -> Outcome {
        self.send_op(None, method, path, content_type, body).await
    }

    /// Sends a request; for a spec operation, the success body must also
    /// satisfy the operation's response contract (the server validates it on
    /// the wire, `response_contract.rs`), so a scenario cannot pass on a
    /// response the real gateway would turn into a 500.
    async fn send_op(
        &self,
        operation_id: Option<&str>,
        method: Method,
        path: &str,
        content_type: &str,
        body: Body,
    ) -> Outcome {
        let app = served_router(&self.server);
        let res = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(path)
                    .header("host", "localhost")
                    .header("content-type", content_type)
                    .body(body)
                    .expect("request"),
            )
            .await
            .expect("response");
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("response body");
        let json: J = if bytes.is_empty() {
            J::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| J::String(String::from_utf8_lossy(&bytes).into()))
        };
        if let Some(op) = operation_id
            && status.is_success()
            && crate::response_contract::is_implemented(op)
        {
            let violations =
                crate::response_contract::validate_operation(op, status.as_u16(), &json);
            assert!(
                violations.is_empty(),
                "{op} answered {status} outside its response contract: {violations:?}"
            );
        }
        if status.is_success() {
            Outcome::Accepted(json)
        } else {
            Outcome::Rejected {
                status: Some(status.as_u16()),
                title: json["title"].as_str().map(str::to_string),
            }
        }
    }

    async fn deploy(&self, files: &[(String, String)]) -> Outcome {
        const BOUNDARY: &str = "conformance-boundary";
        let mut body = String::new();
        for (name, content) in files {
            body.push_str(&format!(
                "--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"resources\"; \
                 filename=\"{name}\"\r\nContent-Type: application/octet-stream\r\n\r\n\
                 {content}\r\n"
            ));
        }
        body.push_str(&format!("--{BOUNDARY}--\r\n"));
        let (method, path) = self.ops["createDeployment"].clone();
        self.send(
            method,
            &path,
            &format!("multipart/form-data; boundary={BOUNDARY}"),
            Body::from(body),
        )
        .await
    }

    /// Read-your-writes barrier. The server projects its read model on an
    /// exporter thread that drains one FIFO channel per shard, so once a fence
    /// write issued *after* every earlier write is visible in the read model,
    /// every earlier write is too. The fence is a uniquely named form: it shows
    /// up in no read the scenarios compare.
    async fn fence(&mut self) {
        self.fences += 1;
        let id = format!("conformance-fence-{}", self.fences);
        let form = json!({ "id": id, "type": "default", "components": [] }).to_string();
        let out = self.deploy(&[(format!("{id}.form"), form)]).await;
        assert!(
            matches!(out, Outcome::Accepted(_)),
            "fence deploy failed: {out:?}"
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while self.server.store.form_by_id(&id).is_none() {
            assert!(
                std::time::Instant::now() < deadline,
                "read model never projected fence {id}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    async fn run(&mut self, step: &Step, vars: &BTreeMap<String, String>) -> Outcome {
        if step.op == "createDeployment" {
            let files: Vec<(String, String)> = step
                .resources
                .iter()
                .map(|n| (n.clone(), resource(n)))
                .collect();
            return self.deploy(&files).await;
        }
        if step.op.starts_with("search") || step.op.starts_with("get") {
            self.fence().await;
        }
        let (method, template) = self
            .ops
            .get(&step.op)
            .unwrap_or_else(|| panic!("spec has no operationId `{}`", step.op))
            .clone();
        let path = fill_path(&template, step, vars);
        let body = match &step.body {
            Some(b) => Body::from(substitute(b, vars).to_string()),
            None => Body::empty(),
        };
        self.send_op(Some(&step.op), method, &path, "application/json", body)
            .await
    }
}

// -------------------------------------------------------------- wasm side --

fn s(v: &J) -> String {
    v.as_str().map(str::to_string).unwrap_or_default()
}

fn vars_json(v: &J) -> String {
    if v.is_null() {
        "{}".into()
    } else {
        v.to_string()
    }
}

/// An optional JSON argument: absent and JSON `null` both map to `None`,
/// matching the server's absent-equals-null handling.
fn opt_json(v: Option<&J>) -> Option<String> {
    v.filter(|v| !v.is_null()).map(J::to_string)
}

/// An optional instruction list as the facade's JSON-array argument.
fn list_json(v: &J) -> String {
    if v.is_null() {
        "[]".into()
    } else {
        v.to_string()
    }
}

/// Run one step through the `TestEngine` method that surfaces the operation.
/// A wasm-bindgen error (`JsValue`) cannot be materialised off-wasm32, so a
/// rejection on the host surfaces as an `Err` or a panic. A ProblemDetail
/// rejection carries its `status`/`title` in the panic message
/// ([`host_rejection`]); a bare-string one (a malformed positional argument)
/// carries neither.
fn wasm_run(eng: &mut TestEngine, step: &Step, vars: &BTreeMap<String, String>) -> Outcome {
    if js_method(step) == "handle" {
        return wasm_handle(eng, step, vars);
    }
    let body = step
        .body
        .as_ref()
        .map(|b| substitute(b, vars))
        .unwrap_or(J::Null);
    let param = |name: &str| -> String {
        let raw = step
            .params
            .get(name)
            .unwrap_or_else(|| panic!("step `{}` needs path param {name}", step.id));
        s(&substitute(&J::String(raw.clone()), vars))
    };
    let result = catch_unwind(AssertUnwindSafe(|| -> Result<String, ()> {
        let r = match js_method(step) {
            "deployDecision" => eng.deploy_decision(&resource(&step.resources[0])),
            "deployForm" => eng.deploy_form(&resource(&step.resources[0])),
            "deployResource" => {
                eng.deploy_resource(&step.resources[0], &resource(&step.resources[0]))
            }
            "deploy" => {
                let mut last = Ok(String::new());
                for name in &step.resources {
                    last = eng.deploy(&resource(name));
                    if last.is_err() {
                        break;
                    }
                }
                last
            }
            "createInstance" => eng.create_instance(
                &s(&body["processDefinitionId"]),
                &vars_json(&body["variables"]),
                body["processDefinitionVersion"]
                    .as_i64()
                    .and_then(|v| i32::try_from(v).ok()),
                opt_json(body.get("tags")),
                body["businessId"].as_str().map(str::to_string),
            ),
            "activateJobs" => eng.activate_jobs(
                &s(&body["type"]),
                body["maxJobsToActivate"]
                    .as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .unwrap_or(1),
                body["timeout"].as_f64().unwrap_or(0.0),
                body["worker"].as_str().unwrap_or("default"),
                body["withLease"].as_bool(),
            ),
            "completeJob" => {
                eng.complete_job(&param("jobKey"), &vars_json(&body["variables"]), None)
            }
            "failJob" => eng.fail_job(
                &param("jobKey"),
                body["retries"]
                    .as_i64()
                    .and_then(|v| i32::try_from(v).ok())
                    .unwrap_or(0),
                &s(&body["errorMessage"]),
                None,
                body["retryBackOff"].as_f64(),
            ),
            "throwError" => eng.throw_error(
                &param("jobKey"),
                &s(&body["errorCode"]),
                &s(&body["errorMessage"]),
                None,
                opt_json(body.get("variables")),
            ),
            "updateRetries" => eng.update_retries(
                &param("jobKey"),
                body["changeset"]["retries"]
                    .as_i64()
                    .and_then(|v| i32::try_from(v).ok())
                    .unwrap_or(0),
                None,
            ),
            "correlateMessage" => eng.correlate_message(
                &s(&body["name"]),
                &s(&body["correlationKey"]),
                &vars_json(&body["variables"]),
            ),
            "broadcastSignal" => {
                eng.broadcast_signal(&s(&body["signalName"]), &vars_json(&body["variables"]))
            }
            "setVariables" => eng.set_variables(
                &param("elementInstanceKey"),
                &vars_json(&body["variables"]),
                body["local"].as_bool().unwrap_or(false),
            ),
            "cancelInstance" => eng.cancel_instance(&param("processInstanceKey")),
            "assignUserTask" => eng.assign_user_task(
                &param("userTaskKey"),
                &s(&body["assignee"]),
                body["allowOverride"].as_bool().unwrap_or(true),
            ),
            "unassignUserTask" => eng.unassign_user_task(&param("userTaskKey")),
            "updateUserTask" => {
                eng.update_user_task(&param("userTaskKey"), &body["changeset"].to_string())
            }
            "completeUserTask" => {
                eng.complete_user_task(&param("userTaskKey"), &vars_json(&body["variables"]))
            }
            "searchProcessInstances" => eng.search_process_instances(&body.to_string()),
            "searchUserTasks" => eng.search_user_tasks(&body.to_string()),
            "searchVariables" => eng.search_variables(&body.to_string(), None),
            "searchIncidents" => eng.search_incidents(&body.to_string()),
            "updateTimeout" => eng.update_timeout(
                &param("jobKey"),
                body["changeset"]["timeout"].as_f64().unwrap_or(0.0),
                None,
            ),
            "getFormByKey" => eng.get_form_by_key(&param("formKey")),
            "getResourceByKey" => eng.get_resource_by_key(&param("resourceKey")),
            "evaluateDecision" => eng.evaluate_decision(
                &s(&body["decisionDefinitionId"]),
                &vars_json(&body["variables"]),
            ),
            "resolveIncident" => eng.resolve_incident(&param("incidentKey")),
            "modify" => eng.modify(
                &param("processInstanceKey"),
                &list_json(&body["activateInstructions"]),
                &list_json(&body["terminateInstructions"]),
            ),
            "migrate" => eng.migrate(
                &param("processInstanceKey"),
                &s(&body["targetProcessDefinitionKey"]),
                &list_json(&body["mappingInstructions"]),
            ),
            "createAgentInstance" => eng.create_agent_instance(&body.to_string()),
            "getAgentInstance" => eng.get_agent_instance(&param("agentInstanceKey")),
            "updateAgentInstance" => {
                eng.update_agent_instance(&param("agentInstanceKey"), &body.to_string())
            }
            "searchAgentInstances" => eng.search_agent_instances(&body.to_string()),
            "searchAgentInstanceHistory" => {
                eng.search_agent_instance_history(&param("agentInstanceKey"), &body.to_string())
            }
            other => panic!("no TestEngine adapter for method `{other}`"),
        };
        r.map_err(|_| ())
    }));
    match result {
        Ok(Ok(text)) => Outcome::Accepted(rest_view(
            eng,
            js_method(step),
            serde_json::from_str(&text).unwrap_or(J::String(text)),
        )),
        Err(payload) if !is_host_rejection(payload.as_ref()) => resume_unwind(payload),
        Err(payload) => host_rejection(payload.as_ref()),
        Ok(Err(())) => Outcome::Rejected {
            status: None,
            title: None,
        },
    }
}

/// The REST response a positional method's answer carries. Positional writes
/// return the post-run snapshot, so `createInstance` answers with the
/// snapshot fields plus the route's `CreateProcessInstanceResult`: the
/// snapshot's own fields (read from `snapshot()`, not listed here) are
/// dropped. `activateJobs` answers a bare array of the route's jobs, each
/// carrying the positional aliases (`POSITIONAL_JOB_ALIASES`): the aliases are
/// dropped and the array wrapped as the route's `JobActivationResult`.
fn rest_view(eng: &TestEngine, method: &str, mut out: J) -> J {
    match method {
        "createInstance" => {
            let snapshot: J =
                serde_json::from_str(&eng.snapshot().expect("snapshot")).expect("snapshot is JSON");
            if let (J::Object(o), J::Object(snap)) = (&mut out, snapshot) {
                for k in snap.keys() {
                    o.remove(k);
                }
                o.remove("created");
            }
            out
        }
        "activateJobs" => {
            if let J::Array(jobs) = &mut out {
                for job in jobs.iter_mut().filter_map(J::as_object_mut) {
                    for (alias, _) in POSITIONAL_JOB_ALIASES {
                        job.remove(*alias);
                    }
                }
            }
            json!({ "jobs": out })
        }
        _ => out,
    }
}

/// The server answer as the positional facade can express it: `activateJobs`
/// deliberately never exposes the deprecated job fields
/// (`POSITIONAL_JOB_HIDDEN`), so they cannot be reconstructed on the wasm side
/// and are dropped from the server's jobs before comparing.
fn positional_projection(method: &str, mut out: J) -> J {
    if method == "activateJobs"
        && let Some(J::Array(jobs)) = out.get_mut("jobs")
    {
        for job in jobs.iter_mut().filter_map(J::as_object_mut) {
            for hidden in POSITIONAL_JOB_HIDDEN {
                job.remove(*hidden);
            }
        }
    }
    out
}

/// A facade rejection on the host: a panic whose message ends with the
/// ProblemDetail fields `problem_err` appends (`[status=… title=… …]`), or
/// a bare-string rejection with neither.
fn host_rejection(payload: &(dyn std::any::Any + Send)) -> Outcome {
    let msg = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or_default();
    let fields = msg
        .rfind(" [status=")
        .and_then(|i| msg[i + 2..].strip_suffix(']'));
    // `status=<n> title=<title> nonRetryable=<bool>`, in that order.
    let field = |name: &str, next: &str| {
        fields.and_then(|f| {
            let rest = &f[f.find(&format!("{name}="))? + name.len() + 1..];
            Some(rest[..rest.find(next)?].to_string())
        })
    };
    Outcome::Rejected {
        status: field("status", " title=").and_then(|v| v.parse().ok()),
        title: field("title", " nonRetryable="),
    }
}

/// Only a panic raised by the facade's host-side `js_err` is a rejection.
/// Any other panic — a missing path param, an unadapted operation, or a
/// genuine engine crash — must fail the test, never masquerade as drift.
fn is_host_rejection(payload: &(dyn std::any::Any + Send)) -> bool {
    let msg = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied());
    msg.is_some_and(|m| m.starts_with(HOST_REJECTION_PREFIX))
}

// -------------------------------------------------------------- comparing --

/// Fields whose value is volatile across the two surfaces (allocated keys,
/// wall/virtual-clock timestamps, opaque lease tokens, and page cursors, which
/// encode allocated keys). The value is replaced by
/// a marker that still records its JSON type, so a key emitted as a number on
/// one side and a string on the other remains a difference.
fn volatile(field: &str) -> bool {
    field.ends_with("Key")
        || (field.ends_with("Date") && !CLIENT_SUPPLIED_DATES.contains(&field))
        // Incident `creationTime` is a clock timestamp too: wall clock on the
        // server, the virtual clock (epoch at start) in wasm.
        || field.ends_with("Time")
        || field == "deadline"
        // Opaque lease tokens; agent history items carry theirs as `jobLease`.
        || field == "jobLeaseToken"
        || field == "jobLease"
        || field.ends_with("Cursor")
}

/// `*Date` fields whose value the client supplies (user-task attributes), so
/// both surfaces must echo it verbatim — never volatile.
const CLIENT_SUPPLIED_DATES: &[&str] = &["dueDate", "followUpDate"];

/// Application-owned payload maps: compared verbatim, never normalised, so a
/// `variables.customerKey` that differs between the surfaces is a difference.
const APPLICATION_PAYLOADS: &[&str] = &["variables", "customHeaders"];

fn normalise(v: &J) -> J {
    match v {
        J::Object(o) => J::Object(
            o.iter()
                .map(|(k, x)| {
                    let x = match x {
                        J::String(_) if volatile(k) => J::String("<volatile:string>".into()),
                        J::Number(_) if volatile(k) => J::String("<volatile:number>".into()),
                        // A list of allocated keys (`elementInstanceKeys`): each
                        // element is volatile, the length and JSON types are not.
                        J::Array(a) if k.ends_with("Keys") => J::Array(
                            a.iter()
                                .map(|e| match e {
                                    J::String(_) => J::String("<volatile:string>".into()),
                                    J::Number(_) => J::String("<volatile:number>".into()),
                                    other => other.clone(),
                                })
                                .collect(),
                        ),
                        _ if APPLICATION_PAYLOADS.contains(&k.as_str()) => x.clone(),
                        _ => normalise(x),
                    };
                    (k.clone(), x)
                })
                .collect(),
        ),
        J::Array(a) => J::Array(a.iter().map(normalise).collect()),
        _ => v.clone(),
    }
}

fn diff(path: &str, server: &J, wasm: &J, out: &mut Vec<String>) {
    match (server, wasm) {
        (J::Object(a), J::Object(b)) => {
            let keys: BTreeSet<&String> = a.keys().chain(b.keys()).collect();
            for k in keys {
                let p = format!("{path}/{k}");
                match (a.get(k), b.get(k)) {
                    (Some(x), Some(y)) => diff(&p, x, y, out),
                    (Some(x), None) => out.push(format!("{p}: server {x}, wasm <absent>")),
                    (None, Some(y)) => out.push(format!("{p}: server <absent>, wasm {y}")),
                    (None, None) => {}
                }
            }
        }
        (J::Array(a), J::Array(b)) if a.len() == b.len() => {
            for (i, (x, y)) in a.iter().zip(b).enumerate() {
                diff(&format!("{path}/{i}"), x, y, out);
            }
        }
        _ if server == wasm => {}
        _ => out.push(format!(
            "{}: server {server}, wasm {wasm}",
            if path.is_empty() { "/" } else { path }
        )),
    }
}

/// The differences between the two surfaces for one step (empty = conforms).
fn compare(step: &Step, server: &Outcome, wasm: &Outcome) -> Vec<String> {
    let mut out = Vec::new();
    match (server, wasm) {
        (Outcome::Accepted(a), Outcome::Accepted(b)) => {
            if step.compare_body {
                let a = positional_projection(js_method(step), a.clone());
                diff("", &normalise(&a), &normalise(b), &mut out);
            }
        }
        (Outcome::Rejected { .. }, Outcome::Rejected { .. }) if server == wasm => {}
        _ => out.push(format!("outcome: server {server:?}, wasm {wasm:?}")),
    }
    out
}

/// Every step's differences, keyed `<scenario>/<step>`.
async fn run_all() -> BTreeMap<String, Vec<String>> {
    let ops = spec_operations();
    let mut results = BTreeMap::new();
    for scenario in scenarios() {
        let mut server = ServerSide {
            server: ServerImpl::default(),
            ops: ops.clone(),
            fences: 0,
        };
        let mut eng = TestEngine::new();
        let mut server_vars = BTreeMap::new();
        let mut wasm_vars = BTreeMap::new();
        for step in &scenario.steps {
            let s_out = server.run(step, &server_vars).await;
            let w_out = wasm_run(&mut eng, step, &wasm_vars);
            capture(&s_out, step, &mut server_vars, "server");
            capture(&w_out, step, &mut wasm_vars, "wasm");
            results.insert(
                format!("{}/{}", scenario.name, step.id),
                compare(step, &s_out, &w_out),
            );
        }
    }
    results
}

#[tokio::test]
async fn server_and_wasm_conform_on_every_scenario() {
    let results = run_all().await;
    let mut gaps = known_gaps();
    if std::env::var_os("UPDATE_CONFORMANCE_GAPS").is_some() {
        for (id, gap) in &mut gaps {
            if let Some(diffs) = results.get(id) {
                gap.diffs.clone_from(diffs);
            }
        }
        let text = serde_json::to_string_pretty(&gaps).expect("serialise known gaps");
        std::fs::write(
            format!("{CONFORMANCE_DIR}/{KNOWN_GAPS_FILE}"),
            format!("{text}\n"),
        )
        .expect("write conformance/known-gaps.json");
    }
    let mut failures = Vec::new();
    for gap in gaps.keys() {
        if !results.contains_key(gap) {
            failures.push(format!(
                "known-gaps.json names `{gap}`, which is not a scenario step"
            ));
        }
    }
    for (id, diffs) in &results {
        match (diffs.is_empty(), gaps.get(id).map(|g| (&g.issue, &g.diffs))) {
            (true, Some((issue, _))) => failures.push(format!(
                "`{id}` now conforms — delete it from known-gaps.json ({issue})"
            )),
            (false, Some((issue, expected))) if diffs != expected => failures.push(format!(
                "`{id}` no longer matches its known-gaps.json baseline ({issue}):\n    \
                     expected: {expected:?}\n    actual:   {diffs:?}"
            )),
            (false, None) => failures.push(format!(
                "`{id}` diverges between server and wasm:\n    {}",
                diffs.join("\n    ")
            )),
            _ => {}
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ------------------------------------------------------------------ guards --

/// The `Surfaced` JS methods `engine-wasm/src/surface_parity.rs` declares
/// (`Surfaced { js_method: "a/b" }` and `read_model_read("c")`).
fn surfaced_js_methods() -> BTreeSet<String> {
    let src = std::fs::read_to_string(SURFACE_PARITY).expect("read surface_parity.rs");
    let mut out = BTreeSet::new();
    for marker in ["js_method: \"", "read_model_read(\""] {
        for chunk in src.split(marker).skip(1) {
            let Some(end) = chunk.find('"') else { continue };
            for m in chunk[..end].split('/') {
                if !m.is_empty() {
                    out.insert(m.to_string());
                }
            }
        }
    }
    out
}

#[test]
fn every_surfaced_wasm_method_has_a_conformance_scenario() {
    let surfaced = surfaced_js_methods();
    assert!(
        surfaced.contains("createInstance") && surfaced.contains("searchVariables"),
        "surface_parity.rs parse found no Surfaced methods: {surfaced:?}"
    );
    let covered: BTreeSet<String> = scenarios()
        .iter()
        .flat_map(|s| s.steps.iter())
        .map(|st| js_method(st).to_string())
        .collect();
    let uncovered: BTreeSet<String> = surfaced
        .difference(&covered)
        .filter(|m| !WASM_ONLY_METHODS.contains(&m.as_str()))
        .cloned()
        .collect();
    let listed: BTreeSet<String> = UNCOVERED_SURFACED_METHODS
        .iter()
        .map(|(m, _)| m.to_string())
        .collect();
    let missing: Vec<_> = uncovered.difference(&listed).collect();
    let stale: Vec<_> = listed.difference(&uncovered).collect();
    assert!(
        missing.is_empty(),
        "Surfaced TestEngine methods with no conformance scenario: {missing:?} — add a step to \
         server/conformance/scenarios.json"
    );
    assert!(
        stale.is_empty(),
        "UNCOVERED_SURFACED_METHODS lists covered or no-longer-surfaced methods: {stale:?} — \
         delete them"
    );
}

#[test]
fn every_scenario_operation_is_a_spec_operation() {
    let ops = spec_operations();
    for scenario in scenarios() {
        for step in &scenario.steps {
            assert!(
                ops.contains_key(&step.op),
                "{}/{}: `{}` is not an operationId in spec/*.yaml",
                scenario.name,
                step.id,
                step.op
            );
        }
    }
}

/// The comparator itself must see the drift classes it exists to catch.
fn bare_step(op: &str) -> Step {
    Step {
        id: "t".into(),
        op: op.into(),
        params: BTreeMap::new(),
        body: None,
        resources: Vec::new(),
        capture: BTreeMap::new(),
        compare_body: true,
        js: None,
    }
}

#[test]
#[should_panic(expected = "OP_TO_JS_METHOD has no entry for `noSuchOperation`")]
fn unadapted_operation_fails_loudly_not_as_rejection() {
    wasm_run(
        &mut TestEngine::new(),
        &bare_step("noSuchOperation"),
        &BTreeMap::new(),
    );
}

#[test]
#[should_panic(expected = "needs path param jobKey")]
fn missing_path_param_fails_loudly_not_as_rejection() {
    wasm_run(
        &mut TestEngine::new(),
        &bare_step("completeJob"),
        &BTreeMap::new(),
    );
}

#[test]
fn facade_rejection_is_a_status_less_rejection() {
    let mut step = bare_step("completeJob");
    step.params.insert("jobKey".into(), "not-a-key".into());
    assert!(matches!(
        wasm_run(&mut TestEngine::new(), &step, &BTreeMap::new()),
        Outcome::Rejected {
            status: None,
            title: None
        }
    ));
    assert!(is_host_rejection(&format!("{HOST_REJECTION_PREFIX}x")));
    assert!(!is_host_rejection(&"index out of bounds"));
}

#[test]
fn facade_problem_rejection_carries_status_and_title() {
    let mut step = bare_step("completeJob");
    step.params
        .insert("jobKey".into(), "2251799813699999".into());
    assert_eq!(
        wasm_run(&mut TestEngine::new(), &step, &BTreeMap::new()),
        Outcome::Rejected {
            status: Some(404),
            title: Some("NOT_FOUND".into())
        }
    );
}

#[test]
fn comparator_flags_key_type_and_shape_drift() {
    let step = Step {
        id: "t".into(),
        op: "searchProcessInstances".into(),
        params: BTreeMap::new(),
        body: None,
        resources: Vec::new(),
        capture: BTreeMap::new(),
        compare_body: true,
        js: None,
    };
    let ok = |v: J| Outcome::Accepted(v);
    // Different key VALUES are volatile and conform.
    assert!(
        compare(
            &step,
            &ok(json!({"jobKey": "1"})),
            &ok(json!({"jobKey": "2"}))
        )
        .is_empty()
    );
    // A key emitted as a number vs a string does not.
    assert!(
        !compare(
            &step,
            &ok(json!({"jobKey": "1"})),
            &ok(json!({"jobKey": 1}))
        )
        .is_empty()
    );
    // A list of keys conforms on values, but not on length or key type.
    let keys = |v: J| ok(json!({ "elementInstanceKeys": v }));
    assert!(compare(&step, &keys(json!(["1"])), &keys(json!(["2"]))).is_empty());
    assert!(!compare(&step, &keys(json!(["1"])), &keys(json!(["1", "2"]))).is_empty());
    assert!(!compare(&step, &keys(json!(["1"])), &keys(json!([1]))).is_empty());
    // A renamed / dropped / null-vs-absent field does not.
    assert!(!compare(&step, &ok(json!({"a": 1})), &ok(json!({"b": 1}))).is_empty());
    assert!(!compare(&step, &ok(json!({"a": null})), &ok(json!({}))).is_empty());
    // A rejection with a status vs a bare one does not.
    let bare = Outcome::Rejected {
        status: None,
        title: None,
    };
    let problem = Outcome::Rejected {
        status: Some(404),
        title: Some("NOT_FOUND".into()),
    };
    assert!(!compare(&step, &problem, &bare).is_empty());
    assert!(!compare(&step, &ok(J::Null), &bare).is_empty());
}

#[test]
fn comparator_keeps_client_supplied_dates_and_payloads_verbatim() {
    let step = bare_step("searchUserTasks");
    let ok = |v: J| Outcome::Accepted(v);
    for field in ["dueDate", "followUpDate"] {
        assert!(
            !compare(
                &step,
                &ok(json!({ field: "2030-01-01T00:00:00Z" })),
                &ok(json!({ field: "2031-01-01T00:00:00Z" }))
            )
            .is_empty(),
            "{field} must not be normalised"
        );
    }
    // Server-generated dates stay volatile.
    assert!(
        compare(
            &step,
            &ok(json!({"creationDate": "a"})),
            &ok(json!({"creationDate": "b"}))
        )
        .is_empty()
    );
    for payload in ["variables", "customHeaders"] {
        for inner in ["customerKey", "deliveryDate", "plain"] {
            assert!(
                !compare(
                    &step,
                    &ok(json!({ "items": [{ payload: { inner: "1" } }] })),
                    &ok(json!({ "items": [{ payload: { inner: "2" } }] }))
                )
                .is_empty(),
                "{payload}.{inner} must be compared verbatim"
            );
        }
    }
}

/// Review #1997 (operator): multipart deployment parity. Every fixture in
/// `conformance/multipart-deploy.json` is POSTed raw to the native router AND
/// to the wasm `handle()` driver; both must answer with the fixture's status
/// and, on success, deploy exactly its resource names. The engine-wasm suite
/// runs the same file against `handle()` alone, so either side drifting fails.
#[tokio::test]
async fn multipart_deploy_fixtures_agree_between_server_and_wasm() {
    let bpmn = resource("conformance-service.bpmn");
    let raw: J = serde_json::from_str(&resource("multipart-deploy.json")).expect("fixtures");
    let ops = spec_operations();
    let (method, path) = ops["createDeployment"].clone();
    let names = |v: &J| -> Vec<String> {
        v["deployments"]
            .as_array()
            .expect("deployments")
            .iter()
            .flat_map(|d| d.as_object().expect("metadata").values())
            .filter_map(|m| m.get("resourceName").and_then(J::as_str))
            .map(str::to_string)
            .collect()
    };
    for f in raw["fixtures"].as_array().expect("fixtures array") {
        let name = s(&f["name"]);
        let ct = s(&f["contentType"]);
        let body = s(&f["body"]).replace("{{BPMN}}", &bpmn);
        let status = f["status"].as_u64().expect("status");
        let expected: Vec<String> = f["resources"]
            .as_array()
            .expect("resources")
            .iter()
            .map(s)
            .collect();

        let server = ServerSide {
            server: ServerImpl::default(),
            ops: ops.clone(),
            fences: 0,
        };
        match server
            .send(method.clone(), &path, &ct, Body::from(body.clone()))
            .await
        {
            Outcome::Accepted(v) => {
                assert_eq!(
                    status, 200,
                    "{name}: server accepted, fixture expects {status}"
                );
                assert_eq!(names(&v), expected, "{name}: server resources");
            }
            Outcome::Rejected { status: got, .. } => {
                assert_eq!(
                    got,
                    Some(u16::try_from(status).expect("u16")),
                    "{name}: server status"
                );
            }
        }

        let mut eng = TestEngine::new();
        let headers = json!({ "content-type": ct }).to_string();
        let res: J =
            serde_json::from_str(&eng.handle("POST", &path, &headers, &body)).expect("res");
        assert_eq!(
            res["status"].as_u64(),
            Some(status),
            "{name}: wasm status {res}"
        );
        if status == 200 {
            let v: J = serde_json::from_str(res["body"].as_str().expect("body")).expect("json");
            assert_eq!(names(&v), expected, "{name}: wasm resources");
        }
    }
}

/// #2020: REST parity between the native router and the wasm `handle()`
/// driver on the request-level seams — the `Content-Type` check (415 before
/// any mutation), `tenantId` handling, and error status + problem body. Every
/// fixture in `conformance/rest-parity.json` is sent raw to BOTH transports,
/// each on a fresh engine with `conformance-service.bpmn` deployed, and the
/// answers must be identical (status, problem, compared body fields, and the
/// resulting process-instance count). The engine-wasm suite runs the same file
/// against `handle()` alone, so either side drifting fails.
#[tokio::test]
async fn rest_parity_fixtures_agree_between_server_and_wasm() {
    let bpmn = resource("conformance-service.bpmn");
    let raw: J = serde_json::from_str(&resource("rest-parity.json")).expect("fixtures");
    let deploy_ct = "multipart/form-data; boundary=b";
    let deploy_body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"svc.bpmn\"\r\n\r\n{bpmn}\r\n--b--\r\n"
    );
    let count_body = r#"{"filter":{}}"#;

    /// One transport's answer: status, content type and raw body.
    struct Res {
        status: u16,
        content_type: String,
        body: String,
    }
    async fn native(
        server: &ServerImpl,
        method: &str,
        path: &str,
        ct: Option<&str>,
        body: &str,
    ) -> Res {
        let app = served_router(server);
        let mut req = Request::builder()
            .method(Method::from_bytes(method.as_bytes()).expect("method"))
            .uri(path)
            .header("host", "localhost");
        if let Some(ct) = ct {
            req = req.header("content-type", ct);
        }
        let res = app
            .oneshot(req.body(Body::from(body.to_string())).expect("request"))
            .await
            .expect("response");
        let status = res.status().as_u16();
        let content_type = res
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        Res {
            status,
            content_type,
            body: String::from_utf8_lossy(&bytes).into_owned(),
        }
    }
    fn wasm(eng: &mut TestEngine, method: &str, path: &str, ct: Option<&str>, body: &str) -> Res {
        let headers = ct.map_or(String::new(), |ct| {
            json!({ "content-type": ct }).to_string()
        });
        let res: J = serde_json::from_str(&eng.handle(method, path, &headers, body)).expect("res");
        Res {
            status: u16::try_from(res["status"].as_u64().expect("status")).expect("u16"),
            content_type: s(&res["headers"]["content-type"]),
            body: s(&res["body"]),
        }
    }
    let count = |r: &Res| -> u64 {
        assert_eq!(r.status, 200, "instance count search: {}", r.body);
        let v: J = serde_json::from_str(&r.body).expect("search json");
        v["page"]["totalItems"].as_u64().expect("totalItems")
    };

    for f in raw["fixtures"].as_array().expect("fixtures array") {
        let name = s(&f["name"]);
        let method = s(&f["method"]);
        let path = s(&f["path"]);
        let ct = f["contentType"].as_str();
        let body = s(&f["body"]).replace("{{BPMN}}", &bpmn);
        let status = u16::try_from(f["status"].as_u64().expect("status")).expect("u16");

        let server = ServerImpl::default();
        let d = native(
            &server,
            "POST",
            "/v2/deployments",
            Some(deploy_ct),
            &deploy_body,
        )
        .await;
        assert_eq!(d.status, 200, "{name}: native setup deploy {}", d.body);
        for (i, st) in f["setup"].as_array().into_iter().flatten().enumerate() {
            let r = native(
                &server,
                &s(&st["method"]),
                &s(&st["path"]),
                st["contentType"].as_str(),
                &s(&st["body"]),
            )
            .await;
            assert_eq!(r.status, 200, "{name}: native setup step {i}: {}", r.body);
        }
        let n = native(&server, &method, &path, ct, &body).await;

        let mut eng = TestEngine::new();
        let d = wasm(
            &mut eng,
            "POST",
            "/v2/deployments",
            Some(deploy_ct),
            &deploy_body,
        );
        assert_eq!(d.status, 200, "{name}: wasm setup deploy {}", d.body);
        for (i, st) in f["setup"].as_array().into_iter().flatten().enumerate() {
            let r = wasm(
                &mut eng,
                &s(&st["method"]),
                &s(&st["path"]),
                st["contentType"].as_str(),
                &s(&st["body"]),
            );
            assert_eq!(r.status, 200, "{name}: wasm setup step {i}: {}", r.body);
        }
        let w = wasm(&mut eng, &method, &path, ct, &body);

        assert_eq!(n.status, status, "{name}: native status, body {}", n.body);
        assert_eq!(w.status, status, "{name}: wasm status, body {}", w.body);

        if status >= 400 {
            // Every wasm rejection is an RFC 9457 ProblemDetail.
            assert_eq!(w.content_type, "application/problem+json", "{name}");
            let wp: J = serde_json::from_str(&w.body).expect("wasm problem");
            assert_eq!(wp["status"].as_u64(), Some(u64::from(status)), "{name}");
            // The native router runs behind the production error-parity
            // layer (#2158), so every native rejection is a ProblemDetail
            // too. Fail closed: no plain-text fallback may mask an
            // error-parity regression (#2226), and the title is always
            // validated alongside the detail.
            assert_eq!(
                n.content_type, "application/problem+json",
                "{name}: native rejection content type, body {}",
                n.body
            );
            let np: J = serde_json::from_str(&n.body)
                .unwrap_or_else(|e| panic!("{name}: native problem body: {e}"));
            assert_eq!(np["status"].as_u64(), Some(u64::from(status)), "{name}");
            assert!(
                np["title"].as_str().is_some_and(|t| !t.is_empty()),
                "{name}: native problem must carry a title: {}",
                n.body
            );
            match f.get("bodyGap") {
                // A tracked native detail the WASM driver does not yet
                // reproduce: it must still differ exactly as recorded.
                Some(gap) => assert_eq!(
                    (s(&np["detail"]).as_str(), s(&wp["detail"]).as_str()),
                    (s(&gap["native"]).as_str(), s(&gap["wasm"]).as_str()),
                    "{name}: bodyGap ({}) changed — update the fixture",
                    s(&gap["issue"])
                ),
                None => assert_eq!(
                    wp["detail"], np["detail"],
                    "{name}: problem detail (wasm vs native)"
                ),
            }
            match f.get("titleGap") {
                // A tracked native title that bypasses the shared
                // engine-core mapping: it must still differ exactly
                // as recorded, so the fix shrinks the fixture.
                Some(gap) => assert_eq!(
                    (&np["title"], &wp["title"]),
                    (&gap["native"], &gap["wasm"]),
                    "{name}: titleGap ({}) changed — update the fixture",
                    s(&gap["issue"])
                ),
                None => assert_eq!(
                    wp["title"], np["title"],
                    "{name}: problem title (wasm vs native)"
                ),
            }
        } else {
            for pointer in f["compare"].as_array().expect("compare") {
                let pointer = s(pointer);
                let nv: J = serde_json::from_str(&n.body).expect("native json");
                let wv: J = serde_json::from_str(&w.body).expect("wasm json");
                assert_eq!(
                    wv.pointer(&pointer),
                    nv.pointer(&pointer),
                    "{name}: {pointer} (wasm vs native)"
                );
                assert!(nv.pointer(&pointer).is_some(), "{name}: {pointer} absent");
            }
        }

        let after = f["instancesAfter"].as_u64().expect("instancesAfter");
        let nc = native(
            &server,
            "POST",
            "/v2/process-instances/search",
            Some("application/json"),
            count_body,
        )
        .await;
        let wc = wasm(
            &mut eng,
            "POST",
            "/v2/process-instances/search",
            Some("application/json"),
            count_body,
        );
        assert_eq!(count(&nc), after, "{name}: native instances after");
        assert_eq!(count(&wc), after, "{name}: wasm instances after");
    }
}

/// #2914: the native-only `authFixtures` of `conformance/rest-parity.json`.
/// The engine-wasm `handle()` driver has no auth gate, so these run only
/// here: the production [`crate::security_gate::SecurityGate`] (static API
/// token, a remote peer) in front of the same error-parity router, exactly as
/// `main` layers it. Every 401/403 must be an RFC 9457
/// `application/problem+json` document, a 401 must keep its
/// `WWW-Authenticate` challenge, and a rejected request executes nothing.
#[tokio::test]
async fn rest_parity_auth_fixtures_reject_with_problem_json() {
    use std::net::{IpAddr, SocketAddr};
    use std::sync::Arc;

    use axum::extract::ConnectInfo;
    use nano_server_net::PeerAddr;
    use nano_server_net::security::WatchedFileFactory;
    use nano_server_net::security::loopback::LoopbackProvider;

    use crate::security_gate::{GateInputs, SecurityGate};

    const TOKEN: &str = "0123456789abcdef0123456789abcdef";
    let bpmn = resource("conformance-service.bpmn");
    let raw: J = serde_json::from_str(&resource("rest-parity.json")).expect("fixtures");
    let fixtures = raw["authFixtures"].as_array().expect("authFixtures array");
    assert!(
        fixtures.iter().any(|f| f["status"] == 401) && fixtures.iter().any(|f| f["status"] == 403),
        "the auth corpus must cover both 401 and 403"
    );
    let deploy_body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"svc.bpmn\"\r\n\r\n{bpmn}\r\n--b--\r\n"
    );
    let remote: IpAddr = [203, 0, 113, 7].into();

    for f in fixtures {
        let name = s(&f["name"]);
        let path = s(&f["path"]);
        let status = u16::try_from(f["status"].as_u64().expect("status")).expect("u16");

        let mut toml = String::new();
        if let Some(grants) = f["grants"].as_array() {
            toml.push_str("[security.authorizations]\nenabled = true\n");
            for g in grants {
                let perms: Vec<String> = g["permissions"]
                    .as_array()
                    .expect("permissions")
                    .iter()
                    .map(|p| format!("\"{}\"", s(p)))
                    .collect();
                toml.push_str(&format!(
                    "[[security.authorizations.grants]]\nowner-type = \"principal\"\nowner-id = \"static:default\"\nresource-type = \"{}\"\nresource-ids = [\"*\"]\npermissions = [{}]\n",
                    s(&g["resourceType"]),
                    perms.join(", ")
                ));
            }
        }
        let gate = SecurityGate::build(
            &crate::config_file::parse(&toml).expect("security config"),
            &WatchedFileFactory::default(),
            GateInputs {
                api_token_env: Some(TOKEN.to_string()),
                loopback: LoopbackProvider::default(),
                exempt: |_| false,
                cluster_secrets: None,
                cluster_header: "x-nano-cluster-secret",
            },
        )
        .expect("security gate");

        let server = ServerImpl::default();
        // The ungated router seeds and counts, so only the request under test
        // crosses the gate.
        let open = |method: Method, path: &str, ct: &str, body: String| {
            let req = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "localhost")
                .header("content-type", ct)
                .body(Body::from(body))
                .expect("request");
            served_router(&server).oneshot(req)
        };
        let d = open(
            Method::POST,
            "/v2/deployments",
            "multipart/form-data; boundary=b",
            deploy_body.clone(),
        )
        .await
        .expect("deploy");
        assert_eq!(d.status(), 200, "{name}: setup deploy");

        let gated = nano_server_net::security::gate::apply_gate(
            served_router(&server).layer(axum::middleware::from_fn(
                crate::security_gate::scope_rest_caller,
            )),
            Arc::new(gate),
        );
        let mut req = Request::builder()
            .method(Method::from_bytes(s(&f["method"]).as_bytes()).expect("method"))
            .uri(&path)
            .header("host", "localhost");
        if let Some(ct) = f["contentType"].as_str() {
            req = req.header("content-type", ct);
        }
        match f["credential"].as_str() {
            Some("valid") => req = req.header("authorization", format!("Bearer {TOKEN}")),
            Some("invalid") => req = req.header("authorization", "Bearer wrong-token"),
            None => {}
            Some(other) => panic!("{name}: unknown credential {other:?}"),
        }
        let mut req = req.body(Body::from(s(&f["body"]))).expect("request");
        req.extensions_mut()
            .insert(ConnectInfo(PeerAddr(SocketAddr::new(remote, 40000))));
        let res = gated.oneshot(req).await.expect("response");

        assert_eq!(res.status().as_u16(), status, "{name}: status");
        let www: Vec<String> = res
            .headers()
            .get_all("www-authenticate")
            .iter()
            .map(|v| v.to_str().expect("ascii").to_string())
            .collect();
        let expected_www: Vec<String> = f["wwwAuthenticate"]
            .as_array()
            .expect("wwwAuthenticate")
            .iter()
            .map(s)
            .collect();
        assert_eq!(www, expected_www, "{name}: WWW-Authenticate");
        let content_type = res
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&bytes).into_owned();
        if status >= 400 {
            assert_eq!(
                content_type, "application/problem+json",
                "{name}: rejection content type, body {body}"
            );
            let p: J = serde_json::from_str(&body)
                .unwrap_or_else(|e| panic!("{name}: problem body: {e}: {body}"));
            assert_eq!(p["type"], "about:blank", "{name}");
            assert_eq!(p["status"].as_u64(), Some(u64::from(status)), "{name}");
            assert_eq!(p["title"], f["title"], "{name}: title");
            assert!(
                p["detail"].as_str().is_some_and(|d| !d.is_empty()),
                "{name}: detail: {body}"
            );
            assert_eq!(p["instance"].as_str(), Some(path.as_str()), "{name}");
        }

        // The search reads the asynchronously projected read model: wait
        // until every committed write (including any unintended one on a
        // rejected request) is projected before counting.
        server
            .await_read_model_projection(std::time::Duration::from_secs(10))
            .await
            .unwrap_or_else(|e| panic!("{name}: read-model projection: {e:?}"));
        let c = open(
            Method::POST,
            "/v2/process-instances/search",
            "application/json",
            r#"{"filter":{}}"#.to_string(),
        )
        .await
        .expect("count");
        let bytes = axum::body::to_bytes(c.into_body(), usize::MAX)
            .await
            .expect("count body");
        let v: J = serde_json::from_slice(&bytes).expect("count json");
        assert_eq!(
            v["page"]["totalItems"], f["instancesAfter"],
            "{name}: instances after"
        );
    }
}

/// Every `(operationId, declared statuses)` of the vendored c8run
/// `spec/documents.yaml`, keyed by `(METHOD, /v2 path template)`.
fn document_spec_operations() -> BTreeMap<(String, String), (String, BTreeSet<u16>)> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../spec/documents.yaml");
    let src = std::fs::read_to_string(path).expect("read spec/documents.yaml");
    let doc: serde_yaml::Value = serde_yaml::from_str(&src).expect("parse spec/documents.yaml");
    let mut ops = BTreeMap::new();
    for (p, item) in doc["paths"].as_mapping().expect("documents paths") {
        let p = format!("/v2{}", p.as_str().expect("path key"));
        for (m, op) in item.as_mapping().expect("path item") {
            let statuses = op["responses"]
                .as_mapping()
                .expect("responses")
                .keys()
                .filter_map(|k| match k {
                    serde_yaml::Value::String(s) => s.parse::<u16>().ok(),
                    serde_yaml::Value::Number(n) => n.as_u64().and_then(|n| u16::try_from(n).ok()),
                    _ => None,
                })
                .collect();
            let id = op["operationId"].as_str().expect("operationId").to_string();
            ops.insert(
                (m.as_str().expect("method").to_ascii_uppercase(), p.clone()),
                (id, statuses),
            );
        }
    }
    ops
}

/// The spec operation a concrete `/v2/documents…` request resolves to: the
/// template whose literal segments match, preferring the most literal one
/// (`/documents/batch` over `/documents/{documentId}`).
fn document_operation<'a>(
    ops: &'a BTreeMap<(String, String), (String, BTreeSet<u16>)>,
    method: &str,
    path: &str,
) -> Option<&'a (String, BTreeSet<u16>)> {
    let path = path.split('?').next().unwrap_or_default();
    let segs: Vec<&str> = path.split('/').collect();
    ops.iter()
        .filter(|((m, t), _)| {
            let ts: Vec<&str> = t.split('/').collect();
            m == method
                && ts.len() == segs.len()
                && ts
                    .iter()
                    .zip(&segs)
                    .all(|(t, s)| t.starts_with('{') || t == s)
        })
        .max_by_key(|((_, t), _)| t.split('/').filter(|s| !s.starts_with('{')).count())
        .map(|(_, v)| v)
}

/// #2905 / #2940: the native-only `documentFixtures` of
/// `conformance/rest-parity.json`, a differential test of the `/v2/documents`
/// API against the vendored c8run spec (`spec/documents.yaml`). Each fixture
/// runs through the production error-parity router plus the document-link
/// route, behind the STRICT response-contract guard, so every answer must
/// match the spec schema declared for its status. On top of that: the
/// fixture's status must be one the spec declares for the operation, every
/// rejection is an RFC 9457 problem, and every documents operation must be
/// covered at its spec success status. The wasm driver does not serve the
/// documents API yet (#3200); engine-wasm pins that no documents operation is
/// routed there and that each of these is still rejected.
#[tokio::test]
async fn rest_parity_document_fixtures_match_the_spec() {
    let raw: J = serde_json::from_str(&resource("rest-parity.json")).expect("fixtures");
    let ops = document_spec_operations();
    assert!(
        !ops.is_empty(),
        "spec/documents.yaml declares no operations"
    );
    let mut covered: BTreeSet<(String, u16)> = BTreeSet::new();

    async fn send(app: &axum::Router, f: &J) -> (u16, Option<String>, Vec<u8>) {
        let mut req = Request::builder()
            .method(Method::from_bytes(s(&f["method"]).as_bytes()).expect("method"))
            .uri(s(&f["path"]))
            .header("host", "localhost");
        if let Some(ct) = f["contentType"].as_str() {
            req = req.header("content-type", ct);
        }
        let res = app
            .clone()
            .oneshot(req.body(Body::from(s(&f["body"]))).expect("request"))
            .await
            .expect("response");
        let status = res.status().as_u16();
        let ct = res
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("body")
            .to_vec();
        (status, ct, bytes)
    }

    let fixtures = raw["documentFixtures"]
        .as_array()
        .expect("documentFixtures");
    assert!(!fixtures.is_empty(), "no documentFixtures");
    for f in fixtures {
        let name = s(&f["name"]);
        let app = served_router(&ServerImpl::default())
            .route(
                &format!("{}{{token}}", crate::documents::LINK_PREFIX),
                axum::routing::get(crate::documents::link_handler),
            )
            .layer(axum::middleware::from_fn(crate::response_contract::guard))
            .layer(axum::middleware::from_fn(
                crate::documents::body_limit_layer,
            ));
        for (i, st) in f["setup"].as_array().into_iter().flatten().enumerate() {
            let (status, _, body) = send(&app, st).await;
            assert_eq!(
                Some(u64::from(status)),
                st["status"].as_u64(),
                "{name}: setup step {i}: {}",
                String::from_utf8_lossy(&body)
            );
        }
        let method = s(&f["method"]);
        let path = s(&f["path"]);
        let (op_id, declared) = document_operation(&ops, &method, &path).unwrap_or_else(|| {
            panic!("{name}: {method} {path} is not a spec/documents.yaml operation")
        });
        let want = u16::try_from(f["status"].as_u64().expect("status")).expect("u16");
        assert!(
            declared.contains(&want),
            "{name}: status {want} is not declared by spec operation {op_id} ({declared:?})"
        );
        let (status, ct, body) = send(&app, f).await;
        let text = String::from_utf8_lossy(&body).into_owned();
        assert_eq!(status, want, "{name}: native status, body {text}");
        assert_eq!(
            ct.as_deref(),
            f["responseContentType"].as_str(),
            "{name}: response content type, body {text}"
        );
        if status >= 400 {
            let p: J = serde_json::from_slice(&body)
                .unwrap_or_else(|e| panic!("{name}: problem body: {e}: {text}"));
            assert_eq!(p["status"].as_u64(), Some(u64::from(status)), "{name}");
            assert!(
                p["title"].as_str().is_some_and(|t| !t.is_empty()),
                "{name}: problem must carry a title: {text}"
            );
        }
        // Validate the body against the spec schema directly, independently of
        // the guard's `NANOBPM_RESPONSE_VALIDATION` mode (which may be off or
        // lenient), so a pass always proves schema conformance.
        if ct.as_deref().is_some_and(|c| c.contains("json")) {
            assert!(
                crate::response_contract::is_implemented(op_id),
                "{name}: operation {op_id} has no response contract to validate against"
            );
            let v: J = serde_json::from_slice(&body)
                .unwrap_or_else(|e| panic!("{name}: json body: {e}: {text}"));
            let violations = crate::response_contract::validate_operation(op_id, status, &v);
            assert!(
                violations.is_empty(),
                "{name}: response violates spec schema for {op_id} {status}: {violations:?}"
            );
        }
        let expect = f["expect"].as_object().expect("expect");
        if !expect.is_empty() {
            let v: J = serde_json::from_slice(&body).expect("success json");
            for (pointer, value) in expect {
                assert_eq!(
                    v.pointer(pointer),
                    Some(value),
                    "{name}: {pointer} in {text}"
                );
            }
        }
        if (200..300).contains(&status) {
            covered.insert((op_id.clone(), status));
        }
    }
    for (id, declared) in ops.values() {
        let success = declared
            .iter()
            .copied()
            .find(|c| (200..300).contains(c))
            .expect("operation has a 2xx response");
        assert!(
            covered.contains(&(id.clone(), success)),
            "spec operation {id} has no documentFixture answering its success status {success}"
        );
    }
}
