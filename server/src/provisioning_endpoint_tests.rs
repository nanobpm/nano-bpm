//! Issue #1294: the console's TypeScript contract for
//! `/console/api/provisioning` (`console/src/lib/api.ts`) is hand-written, so
//! a serde rename on the Rust side would silently drift the wire shape the
//! panel parses. The `provisioning.rs` unit tests call `compute` directly
//! and never exercise the route or its serialized body — this test drives
//! the actual axum route and pins the serialized field names: camelCase on
//! the advice/recommendation fields, kebab-case on the class/confidence
//! enums.
use nano_provisioning_advisor::{Advice, Class, Confidence, Recommendation};
use tower::ServiceExt;

#[tokio::test]
async fn provisioning_endpoint_serializes_the_documented_contract() {
    let app = axum::Router::new().route(
        "/console/api/provisioning",
        axum::routing::get(|| async {
            axum::Json(Advice {
                server_bound: true,
                writer_busy_ratio: 0.93,
                ceiling_throughput: true,
                pending_create_queue: 7,
                shed_delta: 2,
                window_s: 1.0,
                recommendations: vec![Recommendation {
                    job_type: "pay:invoices".to_string(),
                    class: Class::UnderProvisioned,
                    confidence: Confidence::High,
                    backlog: 200,
                    backlog_slope_per_s: 100.0,
                    drain_per_s: 200.0,
                    workers: 4,
                    suggest_worker_delta: 2,
                    rationale: "backlog growing; add ~2 workers.".to_string(),
                }],
            })
        }),
    );

    let response = app
        .oneshot(
            axum::http::Request::builder()
                .uri("/console/api/provisioning")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .expect("route responds");
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body reads");
    let body: serde_json::Value = serde_json::from_slice(&bytes).expect("valid JSON");

    // camelCase top-level advice fields — the exact names the hand-written
    // `ProvisioningAdvice` interface in console/src/lib/api.ts reads.
    assert_eq!(body["serverBound"], true);
    assert_eq!(body["writerBusyRatio"], 0.93);
    assert_eq!(body["ceilingThroughput"], true);
    assert_eq!(body["pendingCreateQueue"], 7);
    assert_eq!(body["shedDelta"], 2);
    assert_eq!(body["windowS"], 1.0);
    assert!(
        body.get("server_bound").is_none(),
        "snake_case leak — serde rename_all camelCase must hold"
    );

    // camelCase recommendation fields + kebab-case enums.
    let rec = &body["recommendations"][0];
    assert_eq!(rec["jobType"], "pay:invoices");
    assert_eq!(rec["class"], "under-provisioned");
    assert_eq!(rec["confidence"], "high");
    assert_eq!(rec["backlog"], 200);
    assert_eq!(rec["backlogSlopePerS"], 100.0);
    assert_eq!(rec["drainPerS"], 200.0);
    assert_eq!(rec["workers"], 4);
    assert_eq!(rec["suggestWorkerDelta"], 2);
    assert_eq!(rec["rationale"], "backlog growing; add ~2 workers.");
    assert!(
        rec.get("job_type").is_none() && rec.get("suggest_worker_delta").is_none(),
        "snake_case leak in the recommendation payload"
    );
}
