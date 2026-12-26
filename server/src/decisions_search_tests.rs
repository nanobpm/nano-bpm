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

/// The seeded server's definition catalog as replication seed events.
async fn mirror_events(server: &ServerImpl) -> Vec<Event> {
    let handle = server.engine_handle_for(0).expect("partition 0");
    handle
        .try_with(|journal| observer_definition_mirror_events(journal.engine().state()))
        .await
        .expect("engine reachable")
}

/// `server` re-pointed at `store`: the same handlers over another read model.
fn with_store(store: readstore::ReadModel) -> ServerImpl {
    ServerImpl {
        store: std::sync::Arc::new(store),
        ..ServerImpl::default()
    }
}

/// The ids of every item of a default page.
async fn default_ids(server: &ServerImpl, defs_route: bool) -> Vec<(String, i64)> {
    let body = json!({ "page": { "limit": 100 } });
    let (items, _) = if defs_route {
        defs(server, body).await
    } else {
        reqs(server, body).await
    };
    let id = if defs_route {
        "decisionDefinitionId"
    } else {
        "decisionRequirementsId"
    };
    let mut ids: Vec<(String, i64)> = items
        .iter()
        .map(|i| {
            (
                i[id].as_str().unwrap_or_default().to_owned(),
                i["version"].as_i64().unwrap_or_default(),
            )
        })
        .collect();
    ids.sort();
    ids
}

/// A shard-less observer serves definitions from its mirror: the default
/// page must not answer an empty 200 while the mirror is populated.
#[tokio::test(flavor = "multi_thread")]
async fn observer_default_search_reads_definition_mirror() {
    let server = seeded().await;
    let model = readstore::ReadModel::from_shards(Vec::new());
    model
        .replace_definition_mirror(&mirror_events(&server).await)
        .expect("mirror");
    let observer = with_store(model);
    for defs_route in [true, false] {
        assert_eq!(
            default_ids(&observer, defs_route).await,
            default_ids(&server, defs_route).await,
            "defs_route={defs_route}"
        );
    }
}

/// Across owned shards a lagging shard still holds a superseded version:
/// the default page answers only the latest version per id.
#[tokio::test(flavor = "multi_thread")]
async fn multi_shard_default_search_keeps_latest_version_per_id() {
    let server = seeded().await;
    let events = mirror_events(&server).await;
    let all: Vec<&Event> = events.iter().collect();
    // A shard that has applied only the first deployment round.
    let stale: Vec<&Event> = events
        .iter()
        .filter(|e| match e {
            Event::DecisionRequirementsDeployed { version, .. }
            | Event::DecisionDeployed { version, .. } => *version == 1,
            _ => true,
        })
        .collect();
    let (fresh_shard, stale_shard) = (
        std::sync::Arc::new(readstore::ReadStore::open(None).expect("open")),
        std::sync::Arc::new(readstore::ReadStore::open(None).expect("open")),
    );
    readstore::ProjectionSink::export_at(&*fresh_shard, None, &all).expect("export");
    readstore::ProjectionSink::export_at(&*stale_shard, None, &stale).expect("export");
    let multi = with_store(readstore::ReadModel::from_shards(vec![
        (0, fresh_shard),
        (1, stale_shard),
    ]));
    for defs_route in [true, false] {
        assert_eq!(
            default_ids(&multi, defs_route).await,
            default_ids(&server, defs_route).await,
            "defs_route={defs_route}"
        );
        // #4310: the in-memory fallback (a sort the layer does not page)
        // reads the filtered rows through the query layer per shard and
        // reconciles them alike — and a filter only the stale version
        // matches answers nothing, as the loader reconciled then filtered.
        for filter in [json!({}), json!({ "version": 1 })] {
            assert_eq!(
                sorted_ids(&multi, defs_route, filter.clone()).await,
                sorted_ids(&server, defs_route, filter.clone()).await,
                "defs_route={defs_route} filter={filter}"
            );
        }
    }
}

/// The ids of every item of a page sorted on `name` (the in-memory fallback).
async fn sorted_ids(server: &ServerImpl, defs_route: bool, filter: J) -> Vec<(String, i64)> {
    let body = json!({
        "filter": filter,
        "sort": [{ "field": "name", "order": "ASC" }],
        "page": { "limit": 100 }
    });
    let (items, _) = if defs_route {
        defs(server, body).await
    } else {
        reqs(server, body).await
    };
    let id = if defs_route {
        "decisionDefinitionId"
    } else {
        "decisionRequirementsId"
    };
    let mut ids: Vec<(String, i64)> = items
        .iter()
        .map(|i| {
            (
                i[id].as_str().unwrap_or_default().to_owned(),
                i["version"].as_i64().unwrap_or_default(),
            )
        })
        .collect();
    ids.sort();
    ids
}

/// Sets bit 63 of `k` when `k` is even: a mix of high-bit (stored as a
/// negative `i64`) and ordinary engine keys.
fn high_bit(k: u64) -> u64 {
    if k.is_multiple_of(2) {
        k | (1 << 63)
    } else {
        k
    }
}

/// Engine keys are `u64` stored as `i64`: a high-bit key must survive the
/// filter, cursor and result conversions on the query-layer path.
#[tokio::test(flavor = "multi_thread")]
async fn high_bit_keys_match_in_memory_path() {
    let server = seeded().await;
    let events: Vec<Event> = mirror_events(&server)
        .await
        .into_iter()
        .map(|mut e| {
            match &mut e {
                Event::DecisionRequirementsDeployed {
                    decision_requirements_key,
                    ..
                } => *decision_requirements_key = high_bit(*decision_requirements_key),
                Event::DecisionDeployed {
                    decision_requirements_key,
                    decision_key,
                    ..
                } => {
                    *decision_requirements_key = high_bit(*decision_requirements_key);
                    *decision_key = high_bit(*decision_key);
                }
                _ => {}
            }
            e
        })
        .collect();
    let refs: Vec<&Event> = events.iter().collect();
    let shard = std::sync::Arc::new(readstore::ReadStore::open(None).expect("open"));
    readstore::ProjectionSink::export_at(&*shard, None, &refs).expect("export");
    let hb = with_store(readstore::ReadModel::from_shards(vec![(0, shard)]));
    let defs_rows = hb.store.decision_definitions();
    let reqs_rows = hb.store.decision_requirements();
    let hd = defs_rows
        .iter()
        .find(|r| r.decision_key >> 63 == 1)
        .expect("a high-bit definition");
    let hr = reqs_rows
        .iter()
        .find(|r| r.drg_key >> 63 == 1)
        .expect("a high-bit requirements");
    for f in [
        json!({}),
        json!({ "decisionDefinitionKey": hd.decision_key.to_string() }),
        json!({ "decisionRequirementsKey": hd.decision_requirements_key.to_string() }),
    ] {
        walk(&hb, true, "decisionDefinitionKey", f).await;
    }
    for f in [
        json!({}),
        json!({ "decisionRequirementsKey": hr.drg_key.to_string() }),
    ] {
        walk(&hb, false, "decisionRequirementsKey", f).await;
    }
    let (all, _) = defs(&hb, json!({ "page": { "limit": 100 } })).await;
    assert_eq!(all.len(), defs_rows.len(), "no high-bit row dropped");
}

/// Whether a search answers 400 (a rejected cursor).
async fn is_400(server: &ServerImpl, defs_route: bool, body: J) -> bool {
    if defs_route {
        let q = serde_json::from_value(body).expect("valid query");
        matches!(
            server.search_decision_definitions_impl(&Some(q)).await,
            Ok(DefSearch::Status400_TheProvidedDataIsNotValid(_))
        )
    } else {
        let q = serde_json::from_value(body).expect("valid query");
        matches!(
            server.search_decision_requirements_impl(&Some(q)).await,
            Ok(ReqSearch::Status400_TheProvidedDataIsNotValid(_))
        )
    }
}

/// A cursor whose row a redeployment replaced between pages is rejected on
/// every path alike (the default keyset page and the in-memory sort).
#[tokio::test(flavor = "multi_thread")]
async fn cursor_replaced_by_redeploy_is_rejected_on_every_path() {
    let server = seeded().await;
    let (_, dp) = defs(&server, json!({ "page": { "limit": 1 } })).await;
    let (_, rp) = reqs(&server, json!({ "page": { "limit": 1 } })).await;
    let dc = dp["endCursor"].as_str().expect("cursor").to_owned();
    let rc = rp["endCursor"].as_str().expect("cursor").to_owned();
    // Redeploy every DRG: every first-page key is replaced.
    for i in 0..DRGS {
        let drg = nanobpmn_engine_core::dmn::parse_dmn(&dmn(i, 7)).expect("valid DMN");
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
    let mut gone = false;
    for _ in 0..500 {
        if server
            .store
            .decision_requirements()
            .iter()
            .all(|r| r.version >= 2)
        {
            gone = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(gone, "redeployment was not projected");
    for (defs_route, cursor, key) in [
        (true, &dc, "decisionDefinitionKey"),
        (false, &rc, "decisionRequirementsKey"),
    ] {
        let page = json!({ "limit": 1, "after": cursor });
        assert!(
            is_400(&server, defs_route, json!({ "page": page })).await,
            "default path, defs_route={defs_route}"
        );
        assert!(
            is_400(
                &server,
                defs_route,
                json!({ "page": page, "sort": [{ "field": key, "order": "ASC" }] })
            )
            .await,
            "in-memory path, defs_route={defs_route}"
        );
    }
}

/// A search's status and JSON body, whatever it answers.
async fn answer(server: &ServerImpl, defs_route: bool, body: J) -> (u16, J) {
    if defs_route {
        let q = serde_json::from_value(body).expect("valid query");
        match server.search_decision_definitions_impl(&Some(q)).await {
            Ok(DefSearch::Status200_TheDecisionDefinitionSearchResult(r)) => {
                (200, serde_json::to_value(&r).expect("json"))
            }
            Ok(DefSearch::Status400_TheProvidedDataIsNotValid(r)) => {
                (400, serde_json::to_value(&r).expect("json"))
            }
            _ => panic!("unexpected answer"),
        }
    } else {
        let q = serde_json::from_value(body).expect("valid query");
        match server.search_decision_requirements_impl(&Some(q)).await {
            Ok(ReqSearch::Status200_TheDecisionRequirementsSearchResult(r)) => {
                (200, serde_json::to_value(&r).expect("json"))
            }
            Ok(ReqSearch::Status400_TheProvidedDataIsNotValid(r)) => {
                (400, serde_json::to_value(&r).expect("json"))
            }
            _ => panic!("unexpected answer"),
        }
    }
}

/// An `after` cursor on a filter that can match no row answers the same on
/// the default keyset path and the in-memory sort: the cursor's row is
/// absent, so both reject it.
#[tokio::test(flavor = "multi_thread")]
async fn unmatchable_filter_with_cursor_answers_alike_on_every_path() {
    let server = seeded().await;
    let (_, dp) = defs(&server, json!({ "page": { "limit": 1 } })).await;
    let (_, rp) = reqs(&server, json!({ "page": { "limit": 1 } })).await;
    let dc = dp["endCursor"].as_str().expect("cursor").to_owned();
    let rc = rp["endCursor"].as_str().expect("cursor").to_owned();
    let cases = [
        (
            true,
            &dc,
            "decisionDefinitionKey",
            json!({ "isLatestVersion": false }),
        ),
        (
            true,
            &dc,
            "decisionDefinitionKey",
            json!({ "tenantId": "other" }),
        ),
        (
            false,
            &rc,
            "decisionRequirementsKey",
            json!({ "tenantId": "other" }),
        ),
    ];
    for (defs_route, cursor, key, filter) in cases {
        let page = json!({ "limit": 1, "after": cursor });
        let layer = answer(
            &server,
            defs_route,
            json!({ "filter": filter, "page": page }),
        )
        .await;
        let mem = answer(
            &server,
            defs_route,
            json!({
                "filter": filter,
                "page": page,
                "sort": [{ "field": key, "order": "ASC" }],
            }),
        )
        .await;
        assert_eq!(layer, mem, "{filter} defs_route={defs_route}");
        assert_eq!(layer.0, 400, "{filter} defs_route={defs_route}");
    }
}

/// #4310: a matching read that exhausts its row budget is a 400 (narrow the
/// filter), never a storage failure (500); other read errors stay failures.
#[test]
fn fallback_rows_classifies_budget_exhaustion_apart_from_failure() {
    use readstore::query::ReadModelError;
    let budget: Result<(Vec<u8>, bool), ReadModelError> =
        Err(ReadModelError::RowBudgetExceeded { budget: 7 });
    assert!(matches!(
        super::fallback_rows(budget),
        super::FallbackRows::BudgetExceeded(7)
    ));
    assert!(matches!(
        super::fallback_rows(Ok((vec![1u8], true))),
        super::FallbackRows::TooMany
    ));
    assert!(matches!(
        super::fallback_rows(Ok((vec![1u8], false))),
        super::FallbackRows::Rows(_)
    ));
    let other: Result<(Vec<u8>, bool), ReadModelError> =
        Err(ReadModelError::UnsupportedColumnValue { column: "x" });
    assert!(matches!(
        super::fallback_rows(other),
        super::FallbackRows::Failed
    ));
}
