//! Differential tests of `searchDecisionInstances` (#3871): the query-layer
//! path (default order, first and `after` pages) returns exactly the rows,
//! order and pages of the in-memory path, for every pushed-down filter field.
//! The in-memory path is forced by an always-true advanced `evaluationDate`
//! filter, which the layer leaves to it, so both read the same order.

use apis::decision_instance::SearchDecisionInstancesResponse as Search;
use nanobpmn_engine_core::dmn::{DecisionType, EvaluatedDecision};
use serde_json::{Value as J, json};

use super::*;

/// Evaluation `i`: `i % 3 + 1` decisions, in one of three process instances
/// (or standalone), failing on every fifth.
fn evaluated(i: u64) -> Event {
    let n = i % 3 + 1;
    let instance_key = if i.is_multiple_of(4) {
        0
    } else {
        1_000 + i % 3
    };
    let evaluated_decisions = (0..n)
        .map(|d| EvaluatedDecision {
            decision_id: format!("dec-{}", (i + d) % 4),
            decision_name: format!("Name {}", (i + d) % 3),
            decision_type: if d == 2 {
                DecisionType::LiteralExpression
            } else {
                DecisionType::DecisionTable
            },
            decision_output: nanobpmn_engine_core::Value::Int(d as i64),
            evaluated_inputs: Vec::new(),
            matched_rules: Vec::new(),
            decision_key: 500 + (i + d) % 4,
            decision_version: (i % 2 + 1) as i32,
        })
        .collect();
    Event::DecisionEvaluated {
        instance_key,
        element_instance_key: if instance_key == 0 { 0 } else { 2_000 + i % 5 },
        element_id: if instance_key == 0 {
            String::new()
        } else {
            "rule".into()
        },
        decision_key: 500 + i % 4,
        decision_id: format!("dec-{}", i % 4),
        decision_output: nanobpmn_engine_core::Value::Null,
        evaluated_decisions,
        evaluated_at: 1_700_000_000_000 + i % 6,
        // Evaluation keys deliberately not in projection order.
        decision_evaluation_key: 9_000 + (i * 7) % 23,
        failure: i
            .is_multiple_of(5)
            .then(|| nanobpmn_engine_core::dmn::EvaluationFailure {
                message: format!("boom {}", i % 2),
                failed_decision_id: format!("dec-{}", i % 4),
            }),
        decision_requirements_key: 70 + i % 2,
        decision_requirements_id: format!("drg-{}", i % 2),
    }
}

const EVALUATIONS: u64 = 23;

fn seeded_store() -> std::sync::Arc<readstore::ReadStore> {
    let store = readstore::ReadStore::open(None).expect("store");
    let events: Vec<Event> = (0..EVALUATIONS).map(evaluated).collect();
    let refs: Vec<&Event> = events.iter().collect();
    store.export(&refs).expect("export");
    std::sync::Arc::new(store)
}

fn server_over(shards: Vec<(u64, std::sync::Arc<readstore::ReadStore>)>) -> ServerImpl {
    ServerImpl {
        store: std::sync::Arc::new(readstore::ReadModel::from_shards(shards)),
        ..ServerImpl::default()
    }
}

/// `(status, items, page)` of one search.
async fn search(server: &ServerImpl, body: J) -> (u16, Vec<J>, J) {
    let q = serde_json::from_value(body).expect("valid query");
    match server.search_decision_instances_impl(&Some(q)).await {
        Ok(Search::Status200_TheDecisionInstanceSearchResult(r)) => {
            let v = serde_json::to_value(&r).expect("json");
            (
                200,
                v["items"].as_array().cloned().unwrap_or_default(),
                v["page"].clone(),
            )
        }
        Ok(Search::Status400_TheProvidedDataIsNotValid(_)) => (400, Vec::new(), J::Null),
        _ => panic!("expected a 200 or a 400"),
    }
}

/// Merges the always-true advanced filter that forces the in-memory path.
fn in_memory(filter: &J) -> J {
    let mut f = filter.clone();
    // An exact `evaluationDate` keeps its meaning in the advanced `$eq` form,
    // which the layer also leaves to the in-memory path; never drop it.
    f["evaluationDate"] = match filter.get("evaluationDate") {
        Some(J::String(d)) => json!({ "$eq": d }),
        _ => json!({ "$gte": "1970-01-01T00:00:00Z" }),
    };
    f
}

/// Walks every forward page of `filter` on both paths and compares them.
async fn walk(server: &ServerImpl, filter: J) {
    for limit in [1u64, 4, 100] {
        let mut sql_after: Option<String> = None;
        let mut mem_after: Option<String> = None;
        let mut seen = 0usize;
        let mut pages = 0usize;
        loop {
            // Bounded: a cursor that does not advance must fail, never hang.
            pages += 1;
            assert!(
                pages <= 200,
                "{filter} limit {limit}: paging did not terminate"
            );
            let page = |after: &Option<String>| match after {
                None => json!({ "limit": limit }),
                Some(a) => json!({ "limit": limit, "after": a }),
            };
            let sql = json!({ "filter": filter, "page": page(&sql_after) });
            let mem = json!({ "filter": in_memory(&filter), "page": page(&mem_after) });
            let (_, a, ap) = search(server, sql).await;
            let (_, b, bp) = search(server, mem).await;
            assert_eq!(a, b, "{filter} limit {limit} after {seen}");
            // Both paths encode the same `(evaluation, idx)` cursor.
            assert_eq!(ap["endCursor"], bp["endCursor"], "{filter} cursor");
            seen += a.len();
            let mem_more = bp["totalItems"].as_i64().unwrap_or(0) > seen as i64;
            let sql_more = ap["hasMoreTotalItems"].as_bool() == Some(true)
                && ap["totalItems"].as_i64().unwrap_or(0) > a.len() as i64;
            assert_eq!(
                sql_more, mem_more,
                "{filter} has-more after {seen}: {ap} vs {bp}"
            );
            if !mem_more {
                assert_eq!(
                    bp["totalItems"].as_i64(),
                    Some(seen as i64),
                    "{filter} total"
                );
                break;
            }
            let (sql_next, mem_next) = (
                ap["endCursor"].as_str().map(str::to_owned),
                bp["endCursor"].as_str().map(str::to_owned),
            );
            assert!(
                mem_next.is_some(),
                "{filter}: a non-final page needs a cursor"
            );
            assert_ne!(mem_next, mem_after, "{filter}: the cursor must advance");
            sql_after = sql_next;
            mem_after = mem_next;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn decision_instance_search_layer_matches_in_memory_path() {
    let store = seeded_store();
    let rows = store.decision_instances();
    assert!(rows.len() > 40, "seed too small: {}", rows.len());
    let server = server_over(vec![(0, store)]);
    // A row in a process instance, so its instance keys are non-zero.
    let r = rows
        .iter()
        .find(|r| r.instance_key != 0 && r.evaluation_failure.is_some())
        .expect("a failed in-process row");
    let date = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(
        i64::try_from(r.evaluation_date_ms).expect("ms"),
    )
    .expect("date")
    .to_rfc3339();
    let filters = [
        json!({}),
        json!({ "decisionEvaluationInstanceKey": r.eval_instance_key }),
        json!({ "state": "FAILED" }),
        json!({ "state": "EVALUATED" }),
        json!({ "evaluationFailure": r.evaluation_failure }),
        json!({ "evaluationDate": date }),
        json!({ "decisionDefinitionId": r.decision_id }),
        json!({ "decisionDefinitionName": r.decision_name }),
        json!({ "decisionDefinitionVersion": r.version }),
        json!({ "decisionDefinitionType": "LITERAL_EXPRESSION" }),
        json!({ "tenantId": "<default>" }),
        json!({ "tenantId": "other" }),
        json!({ "decisionEvaluationKey": r.decision_evaluation_key.to_string() }),
        json!({ "processDefinitionKey": r.process_definition_key }),
        json!({ "processInstanceKey": r.instance_key.to_string() }),
        json!({ "decisionDefinitionKey": r.decision_key.to_string() }),
        json!({ "elementInstanceKey": r.element_instance_key.to_string() }),
        json!({ "rootDecisionDefinitionKey": r.root_decision_key.to_string() }),
        json!({ "decisionRequirementsKey": r.decision_requirements_key.to_string() }),
        json!({ "decisionDefinitionKey": "007" }),
        json!({ "processInstanceKey": "not-a-key" }),
        json!({ "state": "FAILED", "decisionDefinitionId": r.decision_id }),
    ];
    for f in filters {
        walk(&server, f).await;
    }
}

/// A cursor whose row is gone is rejected on both paths, and a filter that
/// matches nothing rejects any cursor, like the in-memory path.
#[tokio::test(flavor = "multi_thread")]
async fn vanished_cursor_is_rejected_on_every_path() {
    let server = server_over(vec![(0, seeded_store())]);
    let (_, _, page) = search(&server, json!({ "page": { "limit": 2 } })).await;
    let cursor = page["endCursor"].as_str().expect("cursor").to_owned();
    // A well-formed cursor for a row that never existed.
    let bogus = query::CursorKey::encode((1u64, 1u64));
    for filter in [json!({}), in_memory(&json!({}))] {
        let body = json!({ "filter": filter, "page": { "limit": 2, "after": bogus } });
        assert_eq!(search(&server, body).await.0, 400, "{filter}");
        let body = json!({
            "filter": { "processInstanceKey": "x" },
            "page": { "limit": 2, "after": cursor },
        });
        assert_eq!(search(&server, body).await.0, 400);
    }
}

/// On a multi-shard node the minted key is unique only per shard, so the
/// handler answers in memory: every row exactly once, with the exact total.
#[tokio::test(flavor = "multi_thread")]
async fn multi_shard_default_search_returns_every_row_once() {
    let a = seeded_store();
    let b = readstore::ReadStore::open(None).expect("store");
    // Evaluation keys are partition-encoded, so unique across shards: shard
    // 1's must not reuse shard 0's (a shared `(evaluation, idx)` cursor key
    // would make the unique-key cursor ambiguous and the walk cycle).
    let mut events: Vec<Event> = (100..110).map(evaluated).collect();
    for e in &mut events {
        if let Event::DecisionEvaluated {
            decision_evaluation_key,
            ..
        } = e
        {
            *decision_evaluation_key += 100_000;
        }
    }
    let refs: Vec<&Event> = events.iter().collect();
    b.export(&refs).expect("export");
    let want = a.decision_instances().len() + b.decision_instances().len();
    let server = server_over(vec![(0, a), (1, std::sync::Arc::new(b))]);
    let mut keys = Vec::new();
    let mut after: Option<String> = None;
    // Bounded: a cursor that does not advance must fail, never hang.
    for _ in 0..=want {
        let page = match &after {
            None => json!({ "limit": 7 }),
            Some(c) => json!({ "limit": 7, "after": c }),
        };
        let (_, items, p) = search(&server, json!({ "page": page })).await;
        assert_eq!(p["totalItems"].as_u64(), Some(want as u64));
        keys.extend(
            items
                .iter()
                .map(|i| i["decisionEvaluationInstanceKey"].clone()),
        );
        if items.len() < 7 {
            break;
        }
        let next = p["endCursor"].as_str().map(str::to_owned);
        assert!(next.is_some(), "a full page must carry an endCursor");
        assert_ne!(next, after, "the cursor must advance");
        after = next;
    }
    assert_eq!(keys.len(), want);
    let unique: std::collections::BTreeSet<String> = keys.iter().map(|k| k.to_string()).collect();
    assert_eq!(unique.len(), want, "every row exactly once");
}
