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
/// Single left-to-right pass: inserted resource/variable text is emitted
/// verbatim and never rescanned, so a captured value containing `${…}` or
/// `{{resource:…}}` is preserved literally. Panics on an unresolved token.
fn substitute(s: &str, res: &BTreeMap<String, String>, vars: &BTreeMap<String, String>) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    loop {
        let var_at = rest.find("${");
        let res_at = rest.find("{{resource:");
        let (at, is_var) = match (var_at, res_at) {
            (None, None) => break,
            (Some(v), Some(r)) if r < v => (r, false),
            (Some(v), _) => (v, true),
            (None, Some(r)) => (r, false),
        };
        out.push_str(&rest[..at]);
        let tail = &rest[at..];
        if is_var {
            let end = tail
                .find('}')
                .unwrap_or_else(|| panic!("unresolved variable in `{s}`"));
            let name = &tail[2..end];
            let value = vars
                .get(name)
                .unwrap_or_else(|| panic!("unresolved variable `${{{name}}}` in `{s}`"));
            out.push_str(value);
            rest = &tail[end + 1..];
        } else {
            let prefix = "{{resource:".len();
            let end = tail
                .find("}}")
                .unwrap_or_else(|| panic!("unterminated resource token in `{s}`"));
            let name = &tail[prefix..end];
            let content = res
                .get(name)
                .unwrap_or_else(|| panic!("unknown resource `{name}` in `{s}`"));
            out.push_str(content);
            rest = &tail[end + 2..];
        }
    }
    out.push_str(rest);
    out
}

#[test]
fn substitute_inserts_values_verbatim() {
    let mut vars = BTreeMap::new();
    vars.insert("a".to_string(), "${z}".to_string());
    vars.insert("z".to_string(), "x".to_string());
    let mut res = BTreeMap::new();
    res.insert("r".to_string(), "<x>${a}</x>".to_string());
    assert_eq!(substitute("[${a}]", &res, &vars), "[${z}]");
    assert_eq!(substitute("${z}-${a}", &res, &vars), "x-${z}");
    assert_eq!(substitute("{{resource:r}}", &res, &vars), "<x>${a}</x>");
}

#[test]
#[should_panic(expected = "unresolved variable")]
fn substitute_rejects_unknown_variable() {
    substitute("${nope}", &BTreeMap::new(), &BTreeMap::new());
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
    res: &BTreeMap<String, String>,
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
                matches(v, got, &format!("{at}/{k}"), res, vars)?;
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
                matches(e, g, &format!("{at}/{i}"), res, vars)?;
            }
            Ok(())
        }
        J::String(s) => {
            let want = substitute(s, res, vars);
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
    if let Err(e) = check_headers(&expect["headers"], &envelope["headers"], res, vars) {
        panic!("{ctx}: {e}");
    }
    let body = &expect["body"];
    let has_captures = step["capture"].as_object().is_some_and(|c| !c.is_empty());
    if body.is_null() && !has_captures {
        if expect.get("body").is_some() {
            assert_eq!(response.body, "", "{ctx}: expected an empty body");
        }
        return;
    }
    if body.is_null() && expect.get("body").is_some() {
        panic!("{ctx}: a step expecting an empty body cannot capture from it");
    }
    let actual: J = serde_json::from_str(&response.body)
        .unwrap_or_else(|e| panic!("{ctx}: body is not JSON ({e}): {}", response.body));
    if !body.is_null() {
        if let Err(e) = matches(body, &actual, "", res, vars) {
            panic!("{ctx}: {e}\nbody: {actual}");
        }
    }
    if let Err(e) = capture(&step["capture"], &actual, vars) {
        panic!("{ctx}: {e}");
    }
}

/// Compare expected headers (substituted like every expected string, README
/// "Substitution") against the envelope's lower-cased response headers.
fn check_headers(
    want: &J,
    got: &J,
    res: &BTreeMap<String, String>,
    vars: &BTreeMap<String, String>,
) -> Result<(), String> {
    for (k, v) in want.as_object().into_iter().flatten() {
        let v = v.as_str().ok_or(format!("header {k}: expected a string"))?;
        let want = substitute(v, res, vars);
        let got = got[k.to_ascii_lowercase()].as_str();
        if got != Some(want.as_str()) {
            return Err(format!("header {k}: expected {want:?}, got {got:?}"));
        }
    }
    Ok(())
}

/// Record each `capture` JSON pointer from the response body into `vars`,
/// independently of whether the body shape is checked.
fn capture(spec: &J, actual: &J, vars: &mut BTreeMap<String, String>) -> Result<(), String> {
    for (var, ptr) in spec.as_object().into_iter().flatten() {
        let ptr = ptr
            .as_str()
            .ok_or(format!("capture {var}: pointer not a string"))?;
        let v = actual
            .pointer(ptr)
            .ok_or(format!("capture {var}: {ptr} absent"))?;
        let v = v.as_str().map_or_else(|| v.to_string(), str::to_string);
        vars.insert(var.clone(), v);
    }
    Ok(())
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
    let res = BTreeMap::from([("r".to_string(), "<xml/>".to_string())]);
    let ok = |e: J, a: J| matches(&e, &a, "", &res, &vars).is_ok();
    assert!(ok(json!({ "a": 1 }), json!({ "a": 1, "extra": true })));
    assert!(!ok(json!({ "a": 1 }), json!({ "b": 1 })));
    assert!(!ok(json!({ "a": 1 }), json!({ "a": 2 })));
    assert!(ok(json!([{ "a": 1 }]), json!([{ "a": 1, "b": 2 }])));
    assert!(!ok(json!([{ "a": 1 }]), json!([{ "a": 1 }, { "a": 1 }])));
    assert!(ok(json!({ "$type": "string" }), json!("x")));
    assert!(!ok(json!({ "$type": "string" }), json!(1)));
    assert!(ok(json!("${k}"), json!("7")));
    assert!(!ok(json!("${k}"), json!("8")));
    // Resources expand in expected strings exactly as in requests.
    assert!(ok(
        json!({ "x": "{{resource:r}}" }),
        json!({ "x": "<xml/>" })
    ));
    assert!(!ok(json!("{{resource:r}}"), json!("{{resource:r}}")));
}

/// Expected header values are substituted before comparison (README).
#[test]
fn expected_headers_are_substituted() {
    use serde_json::json;
    let res = BTreeMap::new();
    let vars = BTreeMap::from([("mt".to_string(), "application/json".to_string())]);
    let got = json!({ "content-type": "application/json" });
    assert!(check_headers(&json!({ "Content-Type": "${mt}" }), &got, &res, &vars).is_ok());
    assert!(check_headers(&json!({ "Content-Type": "text/plain" }), &got, &res, &vars).is_err());
}

/// Captures work without a body expectation and fail on an absent pointer.
#[test]
fn captures_do_not_depend_on_body_expectation() {
    use serde_json::json;
    let mut vars = BTreeMap::new();
    let body = json!({ "key": 42, "s": "x" });
    capture(&json!({ "k": "/key", "s": "/s" }), &body, &mut vars).expect("captures");
    assert_eq!(vars["k"], "42");
    assert_eq!(vars["s"], "x");
    assert!(capture(&json!({ "m": "/missing" }), &body, &mut vars).is_err());
}
