use axum::http::Method;

use super::app_running_gate;

/// Every mutating `/projects/{name}/…` endpoint is gated while running: the
/// classifier returns the project name so the guard can 409 it.
#[test]
fn mutating_project_endpoints_are_gated() {
    let cases: &[(Method, &str)] = &[
        (Method::DELETE, "/console/api/projects/acme"),
        (Method::PUT, "/console/api/projects/acme/config"),
        (Method::PUT, "/console/api/projects/acme/file"),
        (Method::POST, "/console/api/projects/acme/file"),
        (Method::DELETE, "/console/api/projects/acme/file"),
        (Method::POST, "/console/api/projects/acme/rename"),
        (Method::POST, "/console/api/projects/acme/compile"),
        (
            Method::POST,
            "/console/api/projects/acme/update-from-template",
        ),
        (Method::PUT, "/console/api/projects/acme/active-run-config"),
        (Method::POST, "/console/api/projects/acme/data/main/exec"),
        (Method::POST, "/console/api/projects/acme/data/main/script"),
        (Method::POST, "/console/api/projects/acme/data/main/migrate"),
        (
            Method::POST,
            "/console/api/projects/acme/data/main/domaintypes",
        ),
        (Method::POST, "/console/api/projects/acme/triggers"),
        (Method::POST, "/console/api/projects/acme/connectors"),
        // A hypothetical *future* mutating endpoint is gated by default —
        // the defect-class guarantee.
        (Method::POST, "/console/api/projects/acme/some-new-mutation"),
    ];
    for (method, path) in cases {
        assert_eq!(
            app_running_gate(path, method),
            Some("acme"),
            "{method} {path} must be gated while running"
        );
    }
}

/// Read + runtime endpoints stay allowed while running (never gated).
#[test]
fn reads_and_runtime_endpoints_are_allowed() {
    let cases: &[(Method, &str)] = &[
        // lifecycle controls — you must be able to stop/start a live app
        (Method::POST, "/console/api/projects/acme/run"),
        (Method::POST, "/console/api/projects/acme/stop"),
        // row-returning read + write-free preview
        (Method::POST, "/console/api/projects/acme/data/main/query"),
        (
            Method::POST,
            "/console/api/projects/acme/data/main/domaintypes/preview",
        ),
        // runtime ingress
        (Method::POST, "/console/api/projects/acme/triggers/enqueue"),
        (Method::POST, "/console/api/projects/acme/hooks/abc123"),
        // reads of every shape
        (Method::GET, "/console/api/projects/acme"),
        (Method::GET, "/console/api/projects/acme/config"),
        (Method::GET, "/console/api/projects/acme/files"),
        (Method::GET, "/console/api/projects/acme/file"),
        (Method::GET, "/console/api/projects/acme/data/sources"),
        (Method::GET, "/console/api/projects/acme/data/main/schema"),
        (
            Method::GET,
            "/console/api/projects/acme/data/main/migrations",
        ),
        (Method::GET, "/console/api/projects/acme/run-configs"),
        (Method::GET, "/console/api/projects/acme/triggers"),
        (Method::GET, "/console/api/projects/acme/triggers/inbox"),
        (Method::GET, "/console/api/projects/acme/connectors"),
    ];
    for (method, path) in cases {
        assert_eq!(
            app_running_gate(path, method),
            None,
            "{method} {path} must stay allowed while running"
        );
    }
}

/// The runtime/read allowlist is POST-only: a *non-POST* mutating method on
/// an allowlisted path is NOT part of the allowlist and stays gated. Guards
/// the defect class where a future `PUT`/`DELETE` under a runtime prefix
/// (e.g. `PUT /hooks/{id}`) would otherwise bypass the "blocked by default"
/// guarantee.
#[test]
fn allowlisted_paths_are_gated_for_non_post_methods() {
    let cases: &[(Method, &str)] = &[
        (Method::PUT, "/console/api/projects/acme/hooks/abc123"),
        (Method::DELETE, "/console/api/projects/acme/hooks/abc123"),
        (Method::PUT, "/console/api/projects/acme/triggers/enqueue"),
        (Method::DELETE, "/console/api/projects/acme/data/main/query"),
        (Method::PATCH, "/console/api/projects/acme/run"),
    ];
    for (method, path) in cases {
        assert_eq!(
            app_running_gate(path, method),
            Some("acme"),
            "{method} {path} must be gated while running (allowlist is POST-only)"
        );
    }
}

/// The project *collection* (and unrelated console paths) are never gated —
/// creating/importing a project isn't a mutation of a running app.
#[test]
fn collection_and_non_project_paths_are_not_gated() {
    for method in [Method::GET, Method::POST] {
        assert_eq!(app_running_gate("/console/api/projects", &method), None);
        assert_eq!(
            app_running_gate("/console/api/projects/import", &method),
            None
        );
    }
    // A real project literally named `import` must still be gated for any
    // mutating (non-POST, non-read) method — the collection-import exemption
    // is POST-only and can't be abused to bypass the running-app gate.
    for method in [Method::DELETE, Method::PUT, Method::PATCH] {
        assert_eq!(
            app_running_gate("/console/api/projects/import", &method),
            Some("import"),
            "{method} on a project named `import` must be gated while running"
        );
    }
    assert_eq!(
        app_running_gate("/console/api/models/order.bpmn", &Method::PUT),
        None
    );
    assert_eq!(
        app_running_gate("/console/api/topology", &Method::GET),
        None
    );
    assert_eq!(app_running_gate("/console", &Method::POST), None);
}
