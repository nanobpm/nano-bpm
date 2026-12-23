//! Element and wait-state statistics helpers for the process-instance
//! read surface, including the per-process scoping of #2704 (split out of
//! `main.rs`, #3380).

use crate::{instance_collection, models, readstore};

/// Maps an owner's `GetByKey { ProcessInstanceElementStatistics }` answer
/// (#3206 review): 200 decodes the statistics, 404 is an instance the owner
/// does not know (empty statistics, as for an unknown local key), anything
/// else (or a malformed body) is an error — never an empty answer.
pub(crate) fn instance_statistics_from_owner(
    owner: u32,
    status: u16,
    body: Option<serde_json::Value>,
    visible: &nanobpmn_engine_core::identity::read_scope::ReadScope,
) -> Result<models::ProcessInstanceElementStatisticsQueryResult, String> {
    match (status, body) {
        (200, Some(b)) if visible.is_all() => serde_json::from_value(b)
            .map_err(|e| format!("owner node {owner} returned malformed statistics: {e}")),
        // #2704: a restricted caller sees only the element rows of processes
        // it may read, judged by each row's own process on the owner's
        // snapshot. An owner without the split cannot be scoped: fail
        // closed with a server error, never the unscoped counts.
        (200, Some(b)) => {
            let groups = b
                .get("byProcess")
                .and_then(|g| g.as_array())
                .ok_or_else(|| {
                    format!(
                        "owner node {owner} cannot scope process instance statistics yet \
                         (rolling upgrade in progress)"
                    )
                })?;
            let mut admitted = Vec::new();
            for g in groups {
                let pid = g
                    .get("processDefinitionId")
                    .and_then(|p| p.as_str())
                    .ok_or_else(|| format!("owner node {owner} returned malformed statistics"))?;
                let items: Vec<models::ProcessElementStatisticsResult> = serde_json::from_value(
                    g.get("items").cloned().unwrap_or(serde_json::Value::Null),
                )
                .map_err(|e| format!("owner node {owner} returned malformed statistics: {e}"))?;
                if visible.admits(pid) {
                    admitted.extend(items);
                }
            }
            Ok(models::ProcessInstanceElementStatisticsQueryResult::new(
                merge_element_statistics(&admitted),
            ))
        }
        (404, _) => Ok(models::ProcessInstanceElementStatisticsQueryResult::new(
            Vec::new(),
        )),
        (status, _) => Err(format!(
            "owner node {owner} answered {status} for process instance statistics"
        )),
    }
}

/// Counts waiting element instances per element id, sorted by element id
/// (`getProcessInstanceWaitStateStatistics`, #3206). Takes one
/// `(element_instance_key, element_id)` per wait source; an element instance
/// with several waits (a job plus its boundary timer) counts once, while
/// distinct instances of one element (multi-instance executions) each count.
pub(crate) fn wait_state_statistics<'a>(
    waits: impl Iterator<Item = (u64, &'a str)>,
) -> Vec<models::ProcessInstanceWaitStateStatisticsResult> {
    let distinct: std::collections::BTreeSet<(u64, &str)> = waits.collect();
    let mut counts: std::collections::BTreeMap<&str, i64> = std::collections::BTreeMap::new();
    for (_, id) in distinct {
        *counts.entry(id).or_insert(0) += 1;
    }
    counts
        .into_iter()
        .map(
            |(element_id, waiting_count)| models::ProcessInstanceWaitStateStatisticsResult {
                element_id: element_id.to_string(),
                waiting_count,
            },
        )
        .collect()
}

/// Taken flow ids and legacy pairs, each with its origin process id.
pub(crate) type VisibleTakenFlows = (
    Vec<readstore::TakenFlow<String>>,
    Vec<readstore::TakenFlow<(String, String)>>,
);

/// The taken flows `scope` admits (#2704): each by the process it was taken
/// under; one of unknown origin (`''`) only when `scope` admits every
/// process. Returns the flow ids and the legacy `(source, target)` pairs, each
/// with its origin.
pub(crate) fn visible_taken_flows(
    scope: &nanobpmn_engine_core::identity::read_scope::ReadScope,
    ids: Vec<readstore::TakenFlow<String>>,
    pairs: Vec<readstore::TakenFlow<(String, String)>>,
) -> VisibleTakenFlows {
    let visible = |origin: &str| {
        if origin.is_empty() {
            scope.is_all()
        } else {
            scope.admits(origin)
        }
    };
    (
        ids.into_iter()
            .filter(|t| visible(&t.process_definition_id))
            .collect(),
        pairs
            .into_iter()
            .filter(|t| visible(&t.process_definition_id))
            .collect(),
    )
}

/// The ids of the taken `sequenceFlow`s, each once: those in `xml` recorded by
/// id in `flow_ids` (#3241) or, for a legacy event that journaled only its
/// endpoints, whose `(sourceRef, targetRef)` is one of `pairs` (#3206), in
/// document order; then any recorded id the XML does not hold. Unparseable
/// XML resolves no pairs.
pub(crate) fn sequence_flow_ids(
    xml: &str,
    flow_ids: &[String],
    pairs: &[(String, String)],
) -> Vec<String> {
    use nanobpmn_engine_core::xml;
    let recorded: std::collections::HashSet<&str> = flow_ids.iter().map(String::as_str).collect();
    let pairs: std::collections::HashSet<(&str, &str)> = pairs
        .iter()
        .map(|(s, t)| (s.as_str(), t.as_str()))
        .collect();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut ids: Vec<String> = Vec::new();
    for token in xml::tokenize(xml).unwrap_or_default() {
        let xml::Token::Start { name, attrs, .. } = &token else {
            continue;
        };
        if xml::local_name(name) != "sequenceFlow" {
            continue;
        }
        let Some(id) = xml::attr(attrs, "id") else {
            continue;
        };
        let by_pair = matches!(
            (xml::attr(attrs, "sourceRef"), xml::attr(attrs, "targetRef")),
            (Some(source), Some(target)) if pairs.contains(&(source, target))
        );
        if (recorded.contains(id) || by_pair) && seen.insert(id.to_string()) {
            ids.push(id.to_string());
        }
    }
    // A recorded id the current XML no longer holds (the instance migrated
    // away from the definition in force when it took the flow) still counts.
    for id in flow_ids {
        if seen.insert(id.clone()) {
            ids.push(id.clone());
        }
    }
    ids
}

/// Per-element statistics over element instance rows (#3206), ordered by
/// element id: `active` counts active element instances without an incident,
/// `incidents` active ones with an incident, `completed` / `canceled` the
/// completed / terminated ones.
/// The owner's answer to a process-instance element-statistics read: the
/// unscoped `items` plus `byProcess`, the same counts split by each element
/// row's own process id (#2704). A migrated instance keeps its ended
/// source-definition rows under the source process, so the gateway filters
/// the groups by the caller's scope instead of trusting one instance-level
/// check made against a different snapshot.
pub(crate) fn instance_statistics_body(
    rows: &[readstore::ElementInstanceRow],
) -> Result<serde_json::Value, serde_json::Error> {
    let mut body = serde_json::to_value(models::ProcessInstanceElementStatisticsQueryResult::new(
        element_statistics(rows),
    ))?;
    let mut by_process: std::collections::BTreeMap<&str, Vec<instance_collection::ElementFact>> =
        std::collections::BTreeMap::new();
    for row in rows {
        by_process
            .entry(row.process_definition_id.as_str())
            .or_default()
            .push(instance_collection::ElementFact::of(row));
    }
    let groups: Vec<serde_json::Value> = by_process
        .into_iter()
        .map(|(pid, facts)| {
            serde_json::json!({
                "processDefinitionId": pid,
                "items": instance_collection::element_statistics_from_facts(&facts),
            })
        })
        .collect();
    if let Some(obj) = body.as_object_mut() {
        obj.insert("byProcess".to_string(), serde_json::Value::Array(groups));
    }
    Ok(body)
}

/// Element statistics of `rows` restricted to the element rows whose own
/// process `visible` admits (#2704): a row is counted by its own process
/// identity, never by the instance's current one.
pub(crate) fn scoped_element_statistics(
    rows: &[readstore::ElementInstanceRow],
    visible: &nanobpmn_engine_core::identity::read_scope::ReadScope,
) -> Vec<models::ProcessElementStatisticsResult> {
    let admitted: Vec<instance_collection::ElementFact> = rows
        .iter()
        .filter(|r| visible.admits(&r.process_definition_id))
        .map(instance_collection::ElementFact::of)
        .collect();
    instance_collection::element_statistics_from_facts(&admitted)
}

/// Sums per-element statistics groups into one list ordered by element id.
pub(crate) fn merge_element_statistics<'a>(
    groups: impl IntoIterator<Item = &'a models::ProcessElementStatisticsResult>,
) -> Vec<models::ProcessElementStatisticsResult> {
    let mut by_element: std::collections::BTreeMap<String, [i64; 4]> =
        std::collections::BTreeMap::new();
    for g in groups {
        let e = by_element.entry(g.element_id.clone()).or_default();
        e[0] = e[0].saturating_add(g.active);
        e[1] = e[1].saturating_add(g.canceled);
        e[2] = e[2].saturating_add(g.incidents);
        e[3] = e[3].saturating_add(g.completed);
    }
    by_element
        .into_iter()
        .map(|(element_id, [active, canceled, incidents, completed])| {
            models::ProcessElementStatisticsResult {
                element_id,
                active,
                canceled,
                incidents,
                completed,
            }
        })
        .collect()
}

pub(crate) fn element_statistics(
    rows: &[readstore::ElementInstanceRow],
) -> Vec<models::ProcessElementStatisticsResult> {
    let facts: Vec<instance_collection::ElementFact> = rows
        .iter()
        .map(instance_collection::ElementFact::of)
        .collect();
    instance_collection::element_statistics_from_facts(&facts)
}

/// The process-instance filter a process-definition statistics query selects
/// (#3206): the statistics filter is the process-instance filter subset, so it
/// is carried over field for field (by its JSON shape), scoped to the path's
/// process definition key.
pub(crate) fn statistics_instance_filter(
    filter: Option<&models::ProcessDefinitionStatisticsFilter>,
    process_definition_key: &str,
) -> Result<models::ProcessInstanceFilter, String> {
    let mut json = match filter {
        Some(f) => serde_json::to_value(f).map_err(|e| e.to_string())?,
        None => serde_json::Value::Object(Default::default()),
    };
    if let Some(obj) = json.as_object_mut() {
        obj.insert(
            "processDefinitionKey".to_string(),
            serde_json::Value::String(process_definition_key.to_string()),
        );
    }
    let filter: models::ProcessInstanceFilter =
        serde_json::from_value(json).map_err(|e| format!("Invalid statistics filter: {e}"))?;
    // The shared filter contract (spec/process-instances.yaml,
    // `BaseProcessInstanceFilterFields`) rejects both batch-operation ids
    // with a 400 (#3286).
    match crate::conflicting_batch_operation_filter(&filter) {
        Some(detail) => Err(detail),
        None => Ok(filter),
    }
}

/// Per-definition aggregate of message subscriptions.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct MessageSubscriptionStatistics {
    pub(crate) process_definition_key: u64,
    pub(crate) process_definition_id: String,
    pub(crate) subscriptions: i64,
    pub(crate) instances: i64,
}

/// Groups `(process definition key, process definition id, process instance
/// key)` subscription rows by definition key, ordered by key: the count of rows
/// and of distinct non-null instance keys per definition.
pub(crate) fn message_subscription_statistics(
    rows: Vec<(u64, String, Option<u64>)>,
) -> Vec<MessageSubscriptionStatistics> {
    let mut groups: std::collections::BTreeMap<
        u64,
        (String, i64, std::collections::BTreeSet<u64>),
    > = std::collections::BTreeMap::new();
    for (key, id, instance) in rows {
        let group = groups
            .entry(key)
            .or_insert_with(|| (id, 0, std::collections::BTreeSet::new()));
        group.1 = group.1.saturating_add(1);
        if let Some(instance) = instance {
            group.2.insert(instance);
        }
    }
    groups
        .into_iter()
        .map(
            |(key, (id, subscriptions, instances))| MessageSubscriptionStatistics {
                process_definition_key: key,
                process_definition_id: id,
                subscriptions,
                instances: i64::try_from(instances.len()).unwrap_or(i64::MAX),
            },
        )
        .collect()
}
