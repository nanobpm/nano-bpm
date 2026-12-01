//! The language-agnostic REST conformance suite (#997,
//! `spec-conformance/rest/suite.json`), run against the Rust `handle()` ABI.
//!
//! This is the reference runner: every SDK testkit runs the same suite against
//! its own `handle()` binding with the same rules (`spec-conformance/rest/README.md`),
//! so all SDKs observe identical engine behaviour.

use std::collections::BTreeMap;

use serde_json::Value as J;

use super::TestEngine;

const SUITE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../spec-conformance/rest");

fn suite() -> J {
    let raw = std::fs::read_to_string(format!("{SUITE_DIR}/suite.json")).expect("read suite");
    serde_json::from_str(&raw).expect("suite.json parses")
}

/// `name → content` for every resource the suite declares.
fn resources(suite: &J) -> BTreeMap<String, String> {
    suite["resources"]
        .as_object()
        .expect("resources map")
        .iter()
        .map(|(name, file)| {
            let path = format!("{SUITE_DIR}/{}", file.as_str().expect("resource path"));
            let content = std::fs::read_to_string(&path).expect("read resource");
            (name.clone(), content)
        })
        .collect()
}

/// Every named step across all scenarios, for `include`.
fn step_library(suite: &J) -> BTreeMap<String, J> {
    let mut lib = BTreeMap::new();
    for sc in suite["scenarios"].as_array().expect("scenarios") {
        for st in sc["steps"].as_array().expect("steps") {
            if let Some(name) = st["name"].as_str() {
                let dup = lib.insert(name.to_string(), st.clone());
                assert!(dup.is_none(), "step name `{name}` is not unique");
            }
        }
    }
    lib
}

/// Textual substitution of `{{resource:<name>}}` and `${<var>}`.
fn substitute(s: &str, res: &BTreeMap<String, String>, vars: &BTreeMap<String, String>) -> String {
    let mut out = s.to_string();
    for (name, content) in res {
        out = out.replace(&format!("{{{{resource:{name}}}}}"), content);
    }
    for (name, value) in vars {
        out = out.replace(&format!("${{{name}}}"), value);
    }
    assert!(!out.contains("${"), "unresolved variable in `{out}`");
    out
}

fn type_name(v: &J) -> &'static str {
    match v {
        J::Null => "null",
        J::Bool(_) => "boolean",
        J::Number(_) => "number",
        J::String(_) => "string",
        J::Array(_) => "array",
        J::Object(_) => "object",
    }
}

/// Match `actual` against the expected shape (README "Body shapes").
fn matches(
    expected: &J,
    actual: &J,
    at: &str,
    vars: &BTreeMap<String, String>,
) -> Result<(), String> {
    match expected {
        J::Object(o) if o.contains_key("$type") => {
            let want = o["$type"]
                .as_str()
                .ok_or(format!("{at}: $type not a string"))?;
            if type_name(actual) == want {
                Ok(())
            } else {
                Err(format!("{at}: expected a {want}, got {actual}"))
            }
        }
        J::Object(o) => {
            let a = actual
                .as_object()
                .ok_or(format!("{at}: expected an object, got {actual}"))?;
            for (k, v) in o {
                let got = a.get(k).ok_or(format!("{at}/{k}: missing"))?;
                matches(v, got, &format!("{at}/{k}"), vars)?;
            }
            Ok(())
        }
        J::Array(items) => {
            let a = actual
                .as_array()
                .ok_or(format!("{at}: expected an array, got {actual}"))?;
            if a.len() != items.len() {
                return Err(format!(
                    "{at}: expected {} items, got {actual}",
                    items.len()
                ));
            }
            for (i, (e, g)) in items.iter().zip(a).enumerate() {
                matches(e, g, &format!("{at}/{i}"), vars)?;
            }
            Ok(())
        }
        J::String(s) => {
            let want = substitute(s, &BTreeMap::new(), vars);
            if actual.as_str() == Some(want.as_str()) {
                Ok(())
            } else {
                Err(format!("{at}: expected {want:?}, got {actual}"))
            }
        }
        scalar => {
            if scalar == actual {
                Ok(())
            } else {
                Err(format!("{at}: expected {scalar}, got {actual}"))
            }
        }
    }
}

fn run_step(
    eng: &mut TestEngine,
    scenario: &str,
    step: &J,
    res: &BTreeMap<String, String>,
    vars: &mut BTreeMap<String, String>,
) {
    let name = step["name"].as_str().expect("step name");
    let ctx = format!("{scenario}/{name}");
    let req = &step["request"];
    let headers: BTreeMap<String, String> = req["headers"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(k, v)| {
            (
                k.clone(),
                substitute(v.as_str().expect("header"), res, vars),
            )
        })
        .collect();
    let response = eng.handle_request(
        req["method"].as_str().expect("method"),
        &substitute(req["path"].as_str().expect("path"), res, vars),
        &serde_json::to_string(&headers).expect("headers"),
        &substitute(req["body"].as_str().unwrap_or_default(), res, vars),
    );
    // Through the exported JSON envelope exactly as an SDK sees it.
    let envelope: J = serde_json::to_value(&response).expect("envelope");
    let expect = &step["expect"];
    assert_eq!(
        envelope["status"], expect["status"],
        "{ctx}: status ({})",
        response.body
    );
    if let Some(want) = expect["headers"].as_object() {
        for (k, v) in want {
            let got = envelope["headers"][k.to_ascii_lowercase()].as_str();
            assert_eq!(got, v.as_str(), "{ctx}: header {k}");
        }
    }
    let body = &expect["body"];
    if body.is_null() {
        if expect.get("body").is_some() {
            assert_eq!(response.body, "", "{ctx}: expected an empty body");
        }
    } else {
        let actual: J = serde_json::from_str(&response.body)
            .unwrap_or_else(|e| panic!("{ctx}: body is not JSON ({e}): {}", response.body));
        if let Err(e) = matches(body, &actual, "", vars) {
            panic!("{ctx}: {e}\nbody: {actual}");
        }
        for (var, ptr) in step["capture"].as_object().into_iter().flatten() {
            let ptr = ptr.as_str().expect("capture pointer");
            let v = actual
                .pointer(ptr)
                .unwrap_or_else(|| panic!("{ctx}: capture {var}: {ptr} absent"));
            let v = v.as_str().map_or_else(|| v.to_string(), str::to_string);
            vars.insert(var.clone(), v);
        }
    }
}

/// Every scenario passes against `handle()`, each on a fresh engine.
#[test]
fn rest_conformance_suite_passes_against_handle() {
    let suite = suite();
    assert_eq!(suite["formatVersion"], 1, "runner understands format 1");
    let res = resources(&suite);
    let lib = step_library(&suite);
    let scenarios = suite["scenarios"].as_array().expect("scenarios");
    assert!(!scenarios.is_empty());
    for sc in scenarios {
        let scenario = sc["name"].as_str().expect("scenario name");
        let mut eng = TestEngine::new();
        let mut vars = BTreeMap::new();
        for st in sc["steps"].as_array().expect("steps") {
            let step = match st["include"].as_str() {
                Some(name) => lib
                    .get(name)
                    .unwrap_or_else(|| panic!("{scenario}: include `{name}` is not a step")),
                None => st,
            };
            run_step(&mut eng, scenario, step, &res, &mut vars);
        }
    }
}

/// The suite is versioned alongside `spec/`: it pins the vendored spec commit
/// (`spec-patches/upstream.json`), so re-vendoring the spec forces the suite
/// to be re-checked and its pin bumped in the same change.
#[test]
fn suite_pins_the_vendored_spec_commit() {
    let pin: J = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../spec-patches/upstream.json"
        ))
        .expect("read pin"),
    )
    .expect("pin parses");
    assert_eq!(suite()["specCommit"], pin["commit"]);
}

/// The suite covers the lifecycle the issue scopes (#997): deploy, create,
/// activate, complete, search/read, incident and clock.
#[test]
fn suite_covers_the_scoped_lifecycle() {
    let suite = suite();
    let routes: Vec<String> = suite["scenarios"]
        .as_array()
        .expect("scenarios")
        .iter()
        .flat_map(|sc| sc["steps"].as_array().cloned().unwrap_or_default())
        .filter_map(|st| {
            let r = &st["request"];
            Some(format!("{} {}", r["method"].as_str()?, r["path"].as_str()?))
        })
        .collect();
    for needle in [
        "POST /v2/deployments",
        "POST /v2/process-instances",
        "POST /v2/jobs/activation",
        "/completion",
        "/search",
        "POST /v2/incidents/search",
        "PUT /v2/clock",
    ] {
        assert!(
            routes.iter().any(|r| r.contains(needle)),
            "no step exercises `{needle}`"
        );
    }
}

/// The shape matcher rejects what it must, so a passing suite is not vacuous.
#[test]
fn shape_matcher_rejects_mismatches() {
    use serde_json::json;
    let vars = BTreeMap::from([("k".to_string(), "7".to_string())]);
    let ok = |e: J, a: J| matches(&e, &a, "", &vars).is_ok();
    assert!(ok(json!({ "a": 1 }), json!({ "a": 1, "extra": true })));
    assert!(!ok(json!({ "a": 1 }), json!({ "b": 1 })));
    assert!(!ok(json!({ "a": 1 }), json!({ "a": 2 })));
    assert!(ok(json!([{ "a": 1 }]), json!([{ "a": 1, "b": 2 }])));
    assert!(!ok(json!([{ "a": 1 }]), json!([{ "a": 1 }, { "a": 1 }])));
    assert!(ok(json!({ "$type": "string" }), json!("x")));
    assert!(!ok(json!({ "$type": "string" }), json!(1)));
    assert!(ok(json!("${k}"), json!("7")));
    assert!(!ok(json!("${k}"), json!("8")));
}
