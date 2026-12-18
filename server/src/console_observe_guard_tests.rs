use axum::http::Method;

use super::{is_console_authoring_path, observe_should_block};

#[test]
fn observability_reads_pass() {
    for path in [
        "/console/api/topology",
        "/console/api/cluster/health",
        "/console/api/cluster/metrics",
        "/console/api/metrics",
        "/console/api/provisioning",
        "/console/api/instances",
        "/console/api/instances/42",
        "/console/api/traces",
        "/console/api/traces/7/otel",
        "/console/api/workers",
        "/console/api/workers/pay/logs",
        "/console/api/config/server",
        "/console/api/server/update",
        "/console/api/stream",
    ] {
        assert!(
            !observe_should_block(path, &Method::GET),
            "GET {path} must be allowed in observe"
        );
    }
}

#[test]
fn authoring_reads_are_blocked() {
    for path in [
        "/console/api/models",
        "/console/api/models/order.bpmn",
        "/console/api/projects",
        "/console/api/projects/acme",
        "/console/api/projects/acme/files",
        "/console/api/lib",
        "/console/api/lib/file",
        "/console/api/extensions",
        "/console/api/extensions/marketplace",
        "/console/api/worker-sdk",
        "/console/api/urban-types",
        "/console/api/urban-types/index.d.ts",
        "/console/api/config/ide",
    ] {
        assert!(
            observe_should_block(path, &Method::GET),
            "GET {path} must be blocked (authoring) in observe"
        );
    }
}

#[test]
fn mutations_are_blocked_everywhere_under_api() {
    for method in [Method::POST, Method::PUT, Method::DELETE, Method::PATCH] {
        assert!(observe_should_block(
            "/console/api/workers/pay/start",
            &method
        ));
        assert!(observe_should_block(
            "/console/api/config/server/sla",
            &method
        ));
        // even an otherwise-observability path is frozen against writes
        assert!(observe_should_block("/console/api/topology", &method));
    }
}

#[test]
fn non_api_paths_always_pass() {
    for path in [
        "/console",
        "/console/index.html",
        "/console/assets/app.js",
        "/",
    ] {
        assert!(!observe_should_block(path, &Method::GET));
        assert!(!observe_should_block(path, &Method::POST));
    }
}

#[test]
fn authoring_prefix_respects_segment_boundary() {
    assert!(is_console_authoring_path("/console/api/models"));
    assert!(is_console_authoring_path("/console/api/models/x"));
    // a sibling resource that merely shares a textual prefix must not match
    assert!(!is_console_authoring_path("/console/api/models-report"));
    // config/server is observability; config/ide is authoring
    assert!(!is_console_authoring_path("/console/api/config/server"));
    assert!(is_console_authoring_path("/console/api/config/ide"));
    // the server-side HTTP client (issue #2299) is refused in observe mode
    assert!(is_console_authoring_path(
        "/console/api/gateway-proxy/v2/topology"
    ));
}
