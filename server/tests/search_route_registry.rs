//! Search-route registry parity (epic #3641, ADR 0073 seam (e)).
//!
//! The registered routes (`benches/search_routes/<family>.rs`) must equal the
//! server's search route set, derived — not hand-listed — from:
//!
//! * the OpenAPI spec (`spec/*.yaml`), the route table the generated router
//!   (`nanobpm-gateway-rest`) is built from: `operationId` -> (method, path);
//! * the family handler modules (`src/search/<family>.rs`): the generated API
//!   trait dispatches operation `fooBar` to `foo_bar_impl`, so every
//!   `fn <op>_impl` defined in a family module is one search route of that
//!   family.
//!
//! So adding a search handler to a family without registering it (or the
//! reverse, or registering it under the wrong family/method/path) fails here.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

#[path = "../benches/search_routes/mod.rs"]
mod search_routes;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn manifest() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// `operationId` -> (METHOD, path) for every operation in `spec/*.yaml`.
fn spec_operations() -> BTreeMap<String, (String, String)> {
    let mut ops = BTreeMap::new();
    let dir = manifest().join("../spec");
    for entry in std::fs::read_dir(&dir).unwrap() {
        let file = entry.unwrap().path();
        if file.extension().and_then(|e| e.to_str()) != Some("yaml") {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        let (mut path, mut method) = (None::<String>, None::<String>);
        for line in text.lines() {
            if let Some(p) = line.strip_prefix("  /").and_then(|r| r.strip_suffix(':')) {
                path = Some(format!("/{p}"));
                method = None;
            } else if let Some(m) = line
                .strip_prefix("    ")
                .and_then(|l| l.strip_suffix(':'))
                .filter(|m| ["get", "post", "put", "patch", "delete"].contains(m))
            {
                method = Some(m.to_uppercase());
            } else if let (Some(id), Some(p), Some(m)) =
                (line.strip_prefix("      operationId:"), &path, &method)
            {
                ops.insert(id.trim().to_owned(), (m.clone(), p.clone()));
            }
        }
    }
    assert!(
        ops.contains_key("searchJobs"),
        "spec parse found no searchJobs"
    );
    ops
}

fn snake(op: &str) -> String {
    let mut s = String::new();
    for c in op.chars() {
        if c.is_ascii_uppercase() {
            s.push('_');
            s.push(c.to_ascii_lowercase());
        } else {
            s.push(c);
        }
    }
    s
}

/// The `*_impl` fn names defined in `src/search/<family>.rs`.
fn impl_fns(family: &str) -> BTreeSet<String> {
    let src = std::fs::read_to_string(manifest().join(format!("src/search/{family}.rs"))).unwrap();
    src.split("fn ")
        .skip(1)
        .filter_map(|rest| {
            let name: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .collect();
            name.ends_with("_impl").then_some(name)
        })
        .collect()
}

type Route = (String, String, String);

/// The server's search route set per family.
fn server_routes() -> BTreeMap<String, BTreeSet<Route>> {
    let ops = spec_operations();
    let by_impl: BTreeMap<String, &String> = ops
        .keys()
        .map(|op| (format!("{}_impl", snake(op)), op))
        .collect();
    let mut families = BTreeMap::new();
    for entry in std::fs::read_dir(manifest().join("src/search")).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        let Some(family) = name.strip_suffix(".rs").filter(|f| *f != "mod") else {
            continue;
        };
        let mut set = BTreeSet::new();
        for f in impl_fns(family) {
            let op = by_impl.get(&f).unwrap_or_else(|| {
                panic!("src/search/{family}.rs: `{f}` matches no OpenAPI operationId")
            });
            let (m, p) = &ops[*op];
            set.insert(((*op).clone(), m.clone(), p.clone()));
        }
        families.insert(family.to_owned(), set);
    }
    families
}

fn registered_routes() -> BTreeMap<String, BTreeSet<Route>> {
    search_routes::FAMILIES
        .iter()
        .map(|f| {
            let set: BTreeSet<Route> = f
                .routes
                .iter()
                .map(|r| {
                    (
                        r.operation_id.to_owned(),
                        r.method.to_owned(),
                        r.path.to_owned(),
                    )
                })
                .collect();
            assert_eq!(set.len(), f.routes.len(), "{}: duplicate route", f.name);
            (f.name.to_owned(), set)
        })
        .collect()
}

#[test]
fn registered_search_routes_equal_the_server_search_route_set() {
    assert_eq!(registered_routes(), server_routes());
}

#[test]
fn every_route_has_a_positive_budget() {
    for f in search_routes::FAMILIES {
        for r in f.routes {
            assert!(r.budget_ms > 0, "{}: zero budget", r.operation_id);
        }
    }
}

/// A route marked budget-enforced (`expected_over_budget: false`) must
/// actually be measured: the benchmark skips the budget and concurrent-load
/// checks for a probe that returns no rows, so a zero-row probe would carry
/// the flag with no regression coverage. Run at the smoke scale, which has
/// the same table population as the nwf scale.
#[test]
fn every_budget_enforced_route_is_benchmarked() {
    let dir = std::env::temp_dir().join(format!("search-route-registry-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store =
        search_routes::fixture::build(&dir.join("read.db"), &search_routes::fixture::Scale::SMOKE)
            .unwrap();
    let mut unmeasured = Vec::new();
    for f in search_routes::FAMILIES {
        for r in f.routes {
            if !r.expected_over_budget && !(r.probe)(&store).is_benchmarked() {
                unmeasured.push(r.operation_id);
            }
        }
    }
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(
        unmeasured.is_empty(),
        "budget-enforced routes with zero-row probes: {unmeasured:?}"
    );
}

#[test]
fn snake_maps_operation_ids_to_impl_names() {
    assert_eq!(snake("searchJobs"), "search_jobs");
    assert_eq!(
        snake("getProcessDefinitionStatistics"),
        "get_process_definition_statistics"
    );
}
