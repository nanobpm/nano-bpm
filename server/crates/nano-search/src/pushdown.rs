//! Indexed-candidate collectors for the full-scan search endpoints (#1890).
//!
//! Each function derives a [`RowPushdown`] from a search filter's equality /
//! `$in` key predicates via the SAME `query::*_candidates` helpers (and hence
//! the same `Ops` normalisation) the matchers use, so the store can narrow its
//! scan to an indexed superset of the result. The full spec matcher still runs
//! over the candidates, so a pushdown can only ever save work, never change an
//! answer. Only top-level (AND-ed) fields are pushed: an `$or` clause widens
//! the result and is left entirely to the matcher.

use nanobpmn_read_model::RowPushdown;

use crate::{models, query};

/// `searchProcessInstances`: `processInstanceKey` (row key) and
/// `processDefinitionKey`.
pub fn process_instance_pushdown(f: &models::ProcessInstanceFilter) -> RowPushdown {
    RowPushdown {
        keys: query::key_candidates(query::process_instance_key_candidates(
            &f.process_instance_key,
        )),
        instance_keys: None,
        definition_keys: query::process_definition_key_candidates(&f.process_definition_key),
    }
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
        // Non-equality operators pin nothing: no pushdown, full matcher.
        let p = process_instance_pushdown(&de(serde_json::json!({
            "processInstanceKey": {"$neq": "42"},
            "$or": [{"processInstanceKey": "1"}],
        })));
        assert_eq!(p, RowPushdown::default());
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
