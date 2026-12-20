//! Differential tests of the decisions search routes (ADR 0073): the
//! query-layer path (default order, first and `after` pages) returns exactly
//! the rows, order and pages of the in-memory path (forced by an explicit
//! sort on the key, which is the same order), for every filter field.

use apis::decision_definition::SearchDecisionDefinitionsResponse as DefSearch;
use apis::decision_requirements::SearchDecisionRequirementsResponse as ReqSearch;
use serde_json::{Value as J, json};

use super::*;

fn dmn(i: usize, round: usize) -> String {
    format!(
        r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="drg-{i}" name="DRG {g}">
          <decision id="dec-{i}-a" name="Name {a}">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o1" name="result" typeRef="string" />
              <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
                <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
            </decisionTable>
          </decision>
          <decision id="dec-{i}-b" name="Name {b}">
            <decisionTable hitPolicy="UNIQUE">
              <input id="i2"><inputExpression id="e2" typeRef="string"><text>lang</text></inputExpression></input>
              <output id="o2" name="result" typeRef="string" />
              <rule id="r2"><inputEntry id="ie2"><text>"en"</text></inputEntry>
                <outputEntry id="oe2"><text>"hi"</text></outputEntry></rule>
            </decisionTable>
          </decision>
          <!-- revision {round} -->
        </definitions>"##,
        g = i % 2,
        a = i % 3,
        b = (i + 1) % 3,
    )
}

const DRGS: usize = 6;

async fn seeded() -> ServerImpl {
    let server = ServerImpl::default();
    for round in 0..2 {
        for i in 0..DRGS {
            // Redeploy half the DRGs so versions differ.
            if round == 1 && i % 2 == 0 {
                continue;
            }
            let drg = nanobpmn_engine_core::dmn::parse_dmn(&dmn(i, round)).expect("valid DMN");
            let mut names = std::collections::HashMap::new();
            names.insert(drg.id.clone(), format!("r{}.dmn", i % 2));
            server
                .deploy_resources_locally(
                    Vec::new(),
                    &std::collections::HashMap::new(),
                    vec![drg],
                    &names,
                    "<default>",
                )
                .await
                .expect("deploy");
        }
    }
    // Wait for the exporter to project the latest versions.
    for _ in 0..500 {
        let defs = server.store.decision_definitions();
        let reqs = server.store.decision_requirements();
        if defs.len() == DRGS * 2
            && reqs.len() == DRGS
            && reqs.iter().filter(|r| r.version == 2).count() == DRGS / 2
        {
            return server;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("decisions were not projected");
}

async fn defs(server: &ServerImpl, body: J) -> (Vec<J>, J) {
    let q = serde_json::from_value(body).expect("valid query");
    match server.search_decision_definitions_impl(&Some(q)).await {
        Ok(DefSearch::Status200_TheDecisionDefinitionSearchResult(r)) => {
            let v = serde_json::to_value(&r).expect("json");
            (
                v["items"].as_array().cloned().unwrap_or_default(),
                v["page"].clone(),
            )
        }
        _ => panic!("expected a 200"),
    }
}

async fn reqs(server: &ServerImpl, body: J) -> (Vec<J>, J) {
    let q = serde_json::from_value(body).expect("valid query");
    match server.search_decision_requirements_impl(&Some(q)).await {
        Ok(ReqSearch::Status200_TheDecisionRequirementsSearchResult(r)) => {
            let v = serde_json::to_value(&r).expect("json");
            (
                v["items"].as_array().cloned().unwrap_or_default(),
                v["page"].clone(),
            )
        }
        _ => panic!("expected a 200"),
    }
}

/// Walks every forward page of `filter` on both paths and compares them.
async fn walk(server: &ServerImpl, defs_route: bool, key_field: &str, filter: J) {
    for limit in [1u64, 3, 100] {
        let mut sql_after: Option<String> = None;
        let mut mem_after: Option<String> = None;
        let mut seen = 0usize;
        loop {
            let page = |after: &Option<String>| match after {
                None => json!({ "limit": limit }),
                Some(a) => json!({ "limit": limit, "after": a }),
            };
            let sql = json!({ "filter": filter, "page": page(&sql_after) });
            let mem = json!({
                "filter": filter,
                "page": page(&mem_after),
                "sort": [{ "field": key_field, "order": "ASC" }],
            });
            let ((a, ap), (b, bp)) = if defs_route {
                (defs(server, sql).await, defs(server, mem).await)
            } else {
                (reqs(server, sql).await, reqs(server, mem).await)
            };
            assert_eq!(a, b, "{filter} limit {limit} after {seen}");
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
            sql_after = ap["endCursor"].as_str().map(str::to_owned);
            mem_after = bp["endCursor"].as_str().map(str::to_owned);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn decision_definition_search_layer_matches_in_memory_path() {
    let server = seeded().await;
    let rows = server.store.decision_definitions();
    let r = &rows[1];
    let filters = [
        json!({}),
        json!({ "decisionDefinitionId": r.decision_id }),
        json!({ "name": r.name }),
        json!({ "version": r.version }),
        json!({ "decisionRequirementsId": r.decision_requirements_id }),
        json!({ "decisionDefinitionKey": r.decision_key.to_string() }),
        json!({ "decisionRequirementsKey": r.decision_requirements_key.to_string() }),
        json!({ "decisionRequirementsName": r.decision_requirements_name }),
        json!({ "decisionRequirementsVersion": r.decision_requirements_version }),
        json!({ "decisionRequirementsVersion": 2, "name": r.name }),
        json!({ "isLatestVersion": true }),
        json!({ "isLatestVersion": false }),
        json!({ "tenantId": "<default>" }),
        json!({ "tenantId": "other" }),
        json!({ "decisionDefinitionKey": "not-a-key" }),
        json!({ "decisionDefinitionId": "missing" }),
    ];
    for f in filters {
        walk(&server, true, "decisionDefinitionKey", f).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn decision_requirements_search_layer_matches_in_memory_path() {
    let server = seeded().await;
    let rows = server.store.decision_requirements();
    let r = &rows[1];
    let filters = [
        json!({}),
        json!({ "decisionRequirementsName": r.name }),
        json!({ "decisionRequirementsId": r.drg_id }),
        json!({ "decisionRequirementsKey": r.drg_key.to_string() }),
        json!({ "version": 2 }),
        json!({ "resourceName": r.resource_name }),
        json!({ "tenantId": "<default>" }),
        json!({ "tenantId": "other" }),
        json!({ "decisionRequirementsKey": "007" }),
    ];
    for f in filters {
        walk(&server, false, "decisionRequirementsKey", f).await;
    }
}
