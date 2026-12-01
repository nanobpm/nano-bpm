//! The ONE mapping of a journaled standalone decision evaluation onto the REST
//! `EvaluateDecisionResult` (`POST /v2/decision-definitions/evaluation`), shared
//! by the gateway server and engine-wasm's `handle()` driver (#2163), so the two
//! surfaces cannot drift.

use nanobpm_gateway_rest::types::Nullable;
use nanobpmn_engine_core::{Event, Value};
use nanobpmn_read_model::{dmn_decision_type_name, value_to_json};

use crate::models;

/// Serialises a DMN [`Value`] into the JSON-document string the REST decision
/// evaluation result carries in its `output`/`inputValue`/`outputValue` fields
/// (Zeebe encodes these as JSON strings, e.g. `"hallo"`, `42`, `{"x":1}`).
pub fn dmn_value_to_string(value: &Value) -> String {
    serde_json::to_string(&value_to_json(value)).unwrap_or_else(|_| "null".to_string())
}

/// The REST `EvaluateDecisionResult` for a journaled
/// [`Event::DecisionEvaluated`]. `decision_name` / `decision_version` are the
/// root decision's registry metadata (the event does not carry them).
/// `None` when `event` is not a `DecisionEvaluated` identifying its evaluation.
pub fn evaluate_decision_result(
    event: &Event,
    decision_name: String,
    decision_version: i32,
    tenant_id: String,
) -> Option<models::EvaluateDecisionResult> {
    let evaluation_key = event.decision_evaluation_key()?;
    let Event::DecisionEvaluated {
        decision_key,
        decision_id,
        decision_output,
        evaluated_decisions: audit,
        failure,
        decision_requirements_key,
        decision_requirements_id,
        ..
    } = event
    else {
        return None;
    };

    let evaluated_decisions: Vec<models::EvaluatedDecisionResult> = audit
        .iter()
        .enumerate()
        .map(|(i, ed)| {
            let matched_rules = ed
                .matched_rules
                .iter()
                .map(|rule| {
                    let evaluated_outputs = rule
                        .evaluated_outputs
                        .iter()
                        .map(|out| {
                            models::EvaluatedDecisionOutputItem::new(
                                out.output_id.clone(),
                                out.output_name.clone().unwrap_or_default(),
                                dmn_value_to_string(&out.output_value),
                                Nullable::Present(rule.rule_id.clone()),
                                Nullable::Present(rule.rule_index as i32),
                            )
                        })
                        .collect();
                    models::MatchedDecisionRuleItem::new(
                        rule.rule_id.clone(),
                        rule.rule_index as i32,
                        evaluated_outputs,
                    )
                })
                .collect();
            let evaluated_inputs = ed
                .evaluated_inputs
                .iter()
                .map(|inp| {
                    models::EvaluatedDecisionInputItem::new(
                        inp.input_id.clone(),
                        inp.input_name.clone().unwrap_or_default(),
                        dmn_value_to_string(&inp.input_value),
                    )
                })
                .collect();
            models::EvaluatedDecisionResult::new(
                ed.decision_id.clone(),
                ed.decision_name.clone(),
                ed.decision_version,
                dmn_decision_type_name(&ed.decision_type).to_string(),
                dmn_value_to_string(&ed.decision_output),
                tenant_id.clone(),
                matched_rules,
                evaluated_inputs,
                models::DecisionDefinitionKey(ed.decision_key.to_string()),
                nanobpmn_engine_core::dmn::decision_evaluation_instance_key(evaluation_key, i + 1),
            )
        })
        .collect();

    let (failed_id, failure_message) = match failure {
        Some(f) => (
            Nullable::Present(f.failed_decision_id.clone()),
            Nullable::Present(f.message.clone()),
        ),
        None => (Nullable::Null, Nullable::Null),
    };

    // Zeebe reports the evaluation key as both `decisionEvaluationKey` and the
    // deprecated `decisionInstanceKey`.
    Some(models::EvaluateDecisionResult::new(
        decision_id.clone(),
        models::DecisionDefinitionKey(decision_key.to_string()),
        decision_name,
        decision_version,
        models::DecisionEvaluationKey(evaluation_key.to_string()),
        models::DecisionInstanceKey(evaluation_key.to_string()),
        decision_requirements_id.clone(),
        models::DecisionRequirementsKey(decision_requirements_key.to_string()),
        evaluated_decisions,
        failed_id,
        failure_message,
        dmn_value_to_string(decision_output),
        tenant_id,
    ))
}
