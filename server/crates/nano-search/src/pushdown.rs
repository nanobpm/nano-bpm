//! Indexed-candidate collectors for the full-scan search endpoints (#1890).
//!
//! Each function derives a [`RowPushdown`] from a search filter's equality /
//! `$in` key predicates via the SAME `query::*_candidates` helpers (and hence
//! the same `Ops` normalisation) the matchers use, so the store can narrow its
//! scan to an indexed superset of the result. The full spec matcher still runs
//! over the candidates, so a pushdown can only ever save work, never change an
//! answer. Only top-level (AND-ed) fields are pushed: an `$or` clause widens
//! the result and is left entirely to the matcher.

use nanobpmn_engine_core::ProcessInstanceState;
use nanobpmn_read_model::{AgentInstancePushdown, RowPushdown};

use crate::{models, process_instance::process_instance_state_enum, query};

/// `searchProcessInstances`: `processInstanceKey` (row key) and
/// `processDefinitionKey`.
pub fn process_instance_pushdown(f: &models::ProcessInstanceFilter) -> RowPushdown {
    RowPushdown {
        keys: query::key_candidates(query::process_instance_key_candidates(
            &f.process_instance_key,
        )),
        instance_keys: None,
        definition_keys: query::process_definition_key_candidates(&f.process_definition_key),
        states: process_instance_state_pushdown(&f.state),
    }
}

/// Every engine instance state, so the `state` pushdown is DERIVED from the
/// one wire mapping ([`process_instance_state_enum`]) rather than restating
/// it. Kept complete by the exhaustive `all_instance_states_is_complete` test.
const ALL_INSTANCE_STATES: [ProcessInstanceState; 5] = [
    ProcessInstanceState::Active,
    ProcessInstanceState::Completed,
    ProcessInstanceState::Terminated,
    ProcessInstanceState::Terminating,
    ProcessInstanceState::Suspended,
];

/// The engine states whose wire spelling is one of the filter's `state`
/// equality candidates (#3103): `TERMINATED` admits `Terminating` too, exactly
/// as the result projection reports it. `None` when `state` pins no value.
fn process_instance_state_pushdown(
    state: &Option<models::ProcessInstanceStateFilterProperty>,
) -> Option<Vec<ProcessInstanceState>> {
    let wanted = query::process_instance_state_candidates(state)?;
    Some(
        ALL_INSTANCE_STATES
            .into_iter()
            .filter(|s| wanted.contains(&process_instance_state_enum(*s).to_string()))
            .collect(),
    )
}

/// `searchElementInstances`: `elementInstanceKey` and `processInstanceKey`
/// (top-level fields only; the `$or` clauses are left to the matcher).
pub fn element_instance_pushdown(f: &models::ElementInstanceFilter) -> RowPushdown {
    RowPushdown {
        keys: query::key_candidates(f.element_instance_key.as_ref().map(|k| vec![k.0.clone()])),
        instance_keys: query::key_candidates(
            f.process_instance_key.as_ref().map(|k| vec![k.0.clone()]),
        ),
        definition_keys: f.process_definition_key.as_ref().map(|k| vec![k.0.clone()]),
        states: None,
    }
}

/// `searchJobs`: `jobKey` and `processInstanceKey`.
pub fn job_pushdown(f: &models::JobFilter) -> RowPushdown {
    RowPushdown {
        keys: query::key_candidates(query::job_key_candidates(&f.job_key)),
        instance_keys: query::key_candidates(query::process_instance_key_candidates(
            &f.process_instance_key,
        )),
        definition_keys: query::process_definition_key_candidates(&f.process_definition_key),
        states: None,
    }
}

/// `searchIncidents`: `incidentKey` and `processInstanceKey`.
pub fn incident_pushdown(f: &models::IncidentFilter) -> RowPushdown {
    RowPushdown {
        keys: query::key_candidates(query::basic_string_candidates(&f.incident_key)),
        instance_keys: query::key_candidates(query::process_instance_key_candidates(
            &f.process_instance_key,
        )),
        definition_keys: query::process_definition_key_candidates(&f.process_definition_key),
        states: None,
    }
}

/// `searchAgentInstances` (#3398): every key, status and exact-string field
/// the filter pins to a finite value set. `elementInstanceKeys` is not pushed:
/// it matches any ASSOCIATED element instance (a JSON array), not the owning
/// `element_instance_key` column, so narrowing on that column would drop rows.
pub fn agent_instance_pushdown(f: &models::AgentInstanceFilter) -> AgentInstancePushdown {
    AgentInstancePushdown {
        keys: query::key_candidates(query::agent_instance_key_candidates(&f.agent_instance_key)),
        agent_definition_keys: query::key_candidates(query::agent_definition_key_candidates(
            &f.agent_definition_key,
        )),
        process_instance_keys: query::key_candidates(query::process_instance_key_candidates(
            &f.process_instance_key,
        )),
        root_process_instance_keys: query::key_candidates(query::process_instance_key_candidates(
            &f.root_process_instance_key,
        )),
        process_definition_keys: query::key_candidates(query::process_definition_key_candidates(
            &f.process_definition_key,
        )),
        statuses: query::agent_instance_status_candidates(&f.status)
            // The store decodes an unrecognised label as INITIALIZING, so a
            // stored-label predicate cannot admit exactly that status.
            .filter(|s| !s.iter().any(|s| s == "INITIALIZING")),
        process_definition_ids: query::string_candidates(&f.process_definition_id),
        tenant_ids: query::string_candidates(&f.tenant_id),
        // Not a predicate (see above): only a search that matches on the
        // associated keys reads them, off the covering indexes (#3674).
        element_instance_keys: f.element_instance_keys.is_some(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn de<T: serde::de::DeserializeOwned>(v: serde_json::Value) -> T {
        serde_json::from_value(v).expect("valid filter")
    }

    #[test]
    fn process_instance_pushes_key_and_definition() {
        let p = process_instance_pushdown(&de(serde_json::json!({
            "processInstanceKey": "42",
            "processDefinitionKey": {"$in": ["7", "8"]},
        })));
        assert_eq!(p.keys, Some(vec![42]));
        assert_eq!(p.instance_keys, None);
        assert_eq!(p.definition_keys, Some(vec!["7".into(), "8".into()]));
        assert_eq!(p.states, None);
        // `state` pushes the engine states projecting to the wanted spelling:
        // TERMINATED covers the transient Terminating state, and SUSPENDED is
        // its own state (the store maps it to the Active base code).
        use ProcessInstanceState as S;
        let p = process_instance_pushdown(&de(serde_json::json!({"state": "TERMINATED"})));
        assert_eq!(p.states, Some(vec![S::Terminated, S::Terminating]));
        let p = process_instance_pushdown(&de(serde_json::json!({
            "state": {"$in": ["ACTIVE", "SUSPENDED"]},
        })));
        assert_eq!(p.states, Some(vec![S::Active, S::Suspended]));
        let p = process_instance_pushdown(&de(serde_json::json!({
            "state": {"$neq": "ACTIVE"},
        })));
        assert_eq!(p.states, None);
        // Non-equality operators pin nothing: no pushdown, full matcher.
        let p = process_instance_pushdown(&de(serde_json::json!({
            "processInstanceKey": {"$neq": "42"},
            "$or": [{"processInstanceKey": "1"}],
        })));
        assert_eq!(p, RowPushdown::default());
    }

    /// A new engine state fails to compile here until it is listed in
    /// [`ALL_INSTANCE_STATES`] (else a `state` filter could not push it).
    #[test]
    fn all_instance_states_is_complete() {
        for s in ALL_INSTANCE_STATES {
            match s {
                ProcessInstanceState::Active
                | ProcessInstanceState::Completed
                | ProcessInstanceState::Terminated
                | ProcessInstanceState::Terminating
                | ProcessInstanceState::Suspended => {}
            }
        }
        assert_eq!(ALL_INSTANCE_STATES.len(), 5);
    }

    #[test]
    fn agent_status_with_initializing_leaves_the_sql_filter_unset() {
        for status in [
            serde_json::json!("INITIALIZING"),
            serde_json::json!({"$eq": "INITIALIZING"}),
            serde_json::json!({"$in": ["INITIALIZING"]}),
            serde_json::json!({"$in": ["IDLE", "INITIALIZING"]}),
        ] {
            let p = agent_instance_pushdown(&de(serde_json::json!({"status": status.clone()})));
            assert_eq!(
                p.statuses, None,
                "status filter {status} must not be pushed down"
            );
        }
    }

    #[test]
    fn element_instance_pushes_top_level_fields_only() {
        let p = element_instance_pushdown(&de(serde_json::json!({
            "processInstanceKey": "5",
            "$or": [{"elementInstanceKey": "9"}],
        })));
        assert_eq!(p.keys, None, "an $or clause must not narrow the scan");
        assert_eq!(p.instance_keys, Some(vec![5]));
    }

    #[test]
    fn job_and_incident_push_keys() {
        let p = job_pushdown(&de(serde_json::json!({
            "jobKey": {"$eq": "3", "$in": ["3", "4"]},
            "processInstanceKey": {"$in": ["1", "not-a-key"]},
        })));
        assert_eq!(p.keys, Some(vec![3]));
        // A non-numeric candidate can match no row and is dropped.
        assert_eq!(p.instance_keys, Some(vec![1]));
        let p = incident_pushdown(&de(serde_json::json!({
            "incidentKey": "11",
            "processInstanceKey": {"$in": []},
        })));
        assert_eq!(p.keys, Some(vec![11]));
        assert!(p.is_empty_result());
        assert_eq!(
            incident_pushdown(&de(serde_json::json!({"elementId": "x"}))),
            RowPushdown::default()
        );
    }
}
