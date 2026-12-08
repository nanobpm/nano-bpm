//! Native evaluation of a [`DecisionRequirementsGraph`] on Nano's FEEL engine.
//!
//! Decision-table input entries are DMN *unary tests* — a distinct grammar from
//! full FEEL expressions (`> 190`, `"a","b"`, `[1..10]`, `not(…)`, `-`). They are
//! evaluated here on top of [`crate::feel`] against the value of each input
//! expression, honouring every standard hit policy (UNIQUE, FIRST, PRIORITY, ANY,
//! COLLECT with SUM/MIN/MAX/COUNT aggregation, RULE ORDER, OUTPUT ORDER).
//! Required decisions are evaluated first and their results bound into the
//! context, so a decision requirements graph evaluates as a whole.
//!
//! This is Nano's native DMN decision engine, signed for **Sebastian Menski**,
//! creator of Camunda's `engine-dmn`.

use std::collections::{BTreeMap, BTreeSet};

use super::model::{
    Aggregation, Decision, DecisionEvaluationResult, DecisionLogic, DecisionRequirementsGraph,
    DecisionTable, DecisionType, EvaluatedDecision, EvaluatedInput, EvaluatedOutput,
    EvaluationFailure, HitPolicy, MatchedRule, OutputClause,
};
use super::parser::split_top_level_commas;
use crate::feel;
use crate::model::Value;

/// The reserved context variable the input value is bound to while evaluating a
/// unary test (and the target of the DMN input marker `?`).
const INPUT_VAR: &str = "__dmn_input__";

/// The deepest chain of required decisions evaluated under `Bounded` (#2390).
pub(crate) const MAX_REQUIREMENT_DEPTH: usize = 64;

/// Evaluates the decision `decision_id` in `drg` against the variable context
/// `input`, evaluating any required decisions first.
///
/// Never panics and never returns an `Err`: an unresolvable decision, an
/// expression error or a hit-policy violation is reported as a
/// [`DecisionEvaluationResult`] with a [`EvaluationFailure`].
pub fn evaluate(
    drg: &DecisionRequirementsGraph,
    decision_id: &str,
    input: &BTreeMap<String, Value>,
) -> DecisionEvaluationResult {
    let mut ctx = input.clone();
    let mut evaluated = Vec::new();
    let mut done = BTreeSet::new();
    let mut on_stack = BTreeSet::new();
    let mut retained = Retained::default();

    // One step and source budget for every FEEL expression of this
    // evaluation, so its total work does not grow with the rule count (#2608).
    let outcome = crate::feel::with_shared_budget(|| {
        eval_decision(
            drg,
            decision_id,
            &mut ctx,
            &mut evaluated,
            &mut done,
            &mut on_stack,
            &mut retained,
        )
    });
    match outcome {
        Ok(output) => DecisionEvaluationResult {
            decision_id: decision_id.to_string(),
            decision_output: output,
            evaluated_decisions: evaluated,
            failure: None,
        },
        Err(failure) => DecisionEvaluationResult {
            decision_id: decision_id.to_string(),
            decision_output: Value::Null,
            evaluated_decisions: evaluated,
            failure: Some(failure),
        },
    }
}

/// The bytes one decision evaluation retains across all its decisions (#2390):
/// every FEEL expression gets a fresh FEEL budget, so the copies the DMN layer
/// keeps (audit trail, per-rule outputs, hit-policy aggregation, context
/// bindings) are charged here, against the same limit as one FEEL evaluation.
/// Only `Bounded` environments enforce it; `Legacy` keeps the old behaviour.
#[derive(Default)]
struct Retained {
    bytes: u64,
}

impl Retained {
    /// Charges `bytes` raw bytes (copied ids, names and map keys).
    fn charge_bytes(&mut self, bytes: u64, decision: &Decision) -> Result<(), EvaluationFailure> {
        self.charge_raw(bytes, decision)
    }

    /// Charges `copies` copies of `v` before they are made.
    fn charge(
        &mut self,
        v: &Value,
        copies: u64,
        decision: &Decision,
    ) -> Result<(), EvaluationFailure> {
        if !crate::feel::env::bounded() {
            return Ok(());
        }
        self.charge_raw(v.approx_bytes().saturating_mul(copies), decision)
    }

    fn charge_raw(&mut self, bytes: u64, decision: &Decision) -> Result<(), EvaluationFailure> {
        if !crate::feel::env::bounded() {
            return Ok(());
        }
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes > crate::feel::MAX_EVAL_ELEMENTS {
            return Err(EvaluationFailure {
                message: format!(
                    "evaluating decision '{}' exceeded the budget of {} retained bytes",
                    decision.id,
                    crate::feel::MAX_EVAL_ELEMENTS
                ),
                failed_decision_id: decision.id.clone(),
            });
        }
        Ok(())
    }
}

/// Recursively evaluates a decision and its requirements, binding each result
/// into `ctx` under the decision's result name. Appends an [`EvaluatedDecision`]
/// for every decision it evaluates (including a failing one).
fn eval_decision(
    drg: &DecisionRequirementsGraph,
    decision_id: &str,
    ctx: &mut BTreeMap<String, Value>,
    evaluated: &mut Vec<EvaluatedDecision>,
    done: &mut BTreeSet<String>,
    on_stack: &mut BTreeSet<String>,
    retained: &mut Retained,
) -> Result<Value, EvaluationFailure> {
    let decision = drg.decision(decision_id).ok_or_else(|| EvaluationFailure {
        message: format!("no decision found with id '{decision_id}'"),
        failed_decision_id: decision_id.to_string(),
    })?;

    if done.contains(decision_id) {
        // Already evaluated via another requirement path; its result is in ctx.
        return Ok(ctx
            .get(decision.result_name())
            .cloned()
            .unwrap_or(Value::Null));
    }
    // A long chain of required decisions recurses once per link; the chain can
    // be built from sibling decisions in a shallow document, so XML nesting
    // does not bound it. Cap it under `Bounded` (#2390).
    if crate::feel::env::bounded() && on_stack.len() >= MAX_REQUIREMENT_DEPTH {
        evaluated.push(failed_entry(decision));
        return Err(EvaluationFailure {
            message: format!(
                "decision '{decision_id}' exceeds the maximum decision requirement depth of {MAX_REQUIREMENT_DEPTH}"
            ),
            failed_decision_id: decision_id.to_string(),
        });
    }
    if !on_stack.insert(decision_id.to_string()) {
        // Audit the decision that closes the cycle so the trail ends with the
        // failed decision (the invariant the FAILED-row projection relies on).
        evaluated.push(failed_entry(decision));
        return Err(EvaluationFailure {
            message: format!(
                "the decision requirements graph has a cycle involving decision '{decision_id}'"
            ),
            failed_decision_id: decision_id.to_string(),
        });
    }

    for required in &decision.required_decisions {
        if drg.decision(required).is_none() {
            // An unresolvable requirement fails the *requiring* decision, which
            // is audited as the last evaluated decision.
            on_stack.remove(decision_id);
            evaluated.push(failed_entry(decision));
            return Err(EvaluationFailure {
                message: format!(
                    "decision '{}' requires decision '{required}', which is not in the decision requirements graph",
                    decision.id
                ),
                failed_decision_id: decision.id.clone(),
            });
        }
        // A failing requirement has already audited itself as the last entry.
        eval_decision(drg, required, ctx, evaluated, done, on_stack, retained)?;
    }

    let result = eval_logic(decision, ctx, evaluated, retained).and_then(|output| {
        // Hit-policy aggregation composes rule outputs into new nesting
        // levels: bound the decision output the engine will store (#2390).
        // Legacy entries keep the previous behaviour.
        if crate::feel::env::bounded() && output.depth_exceeds(crate::model::MAX_STORED_VALUE_DEPTH)
        {
            // eval_logic already audited this decision; replace that entry
            // with the failed one pushed below.
            evaluated.pop();
            Err(EvaluationFailure {
                message: format!(
                    "the output of decision '{}' nests deeper than the maximum stored depth of {}",
                    decision.id,
                    crate::model::MAX_STORED_VALUE_DEPTH
                ),
                failed_decision_id: decision.id.clone(),
            })
        } else {
            Ok(output)
        }
    });
    on_stack.remove(decision_id);

    match result {
        Ok(output) => {
            ctx.insert(decision.result_name().to_string(), output.clone());
            done.insert(decision_id.to_string());
            Ok(output)
        }
        Err(failure) => {
            // Audit the decision that failed as the last evaluated decision, as
            // Zeebe's DMN audit log does (its `failedDecisionId` is the last
            // evaluated decision, which the exporter marks FAILED). It has no
            // output; its partial inputs/rules are not retained.
            evaluated.push(failed_entry(decision));
            Err(failure)
        }
    }
}

/// The audit entry for a decision that failed: no output, no partial
/// inputs/rules.
fn failed_entry(decision: &Decision) -> EvaluatedDecision {
    EvaluatedDecision {
        decision_id: decision.id.clone(),
        decision_name: decision.name.clone(),
        decision_type: decision.decision_type(),
        decision_output: Value::Null,
        evaluated_inputs: Vec::new(),
        matched_rules: Vec::new(),
        decision_key: 0,
        decision_version: 0,
    }
}

/// Evaluates a single decision's logic (not its requirements), recording an
/// [`EvaluatedDecision`].
fn eval_logic(
    decision: &Decision,
    ctx: &BTreeMap<String, Value>,
    evaluated: &mut Vec<EvaluatedDecision>,
    retained: &mut Retained,
) -> Result<Value, EvaluationFailure> {
    match &decision.logic {
        DecisionLogic::LiteralExpression(text) => {
            let output = feel::eval(text, ctx).map_err(|e| EvaluationFailure {
                message: format!(
                    "failed to evaluate literal expression of decision '{}': {}",
                    decision.id, e.0
                ),
                failed_decision_id: decision.id.clone(),
            })?;
            // The audit copy and the context binding.
            retained.charge(&output, 2, decision)?;
            evaluated.push(EvaluatedDecision {
                decision_id: decision.id.clone(),
                decision_name: decision.name.clone(),
                decision_type: DecisionType::LiteralExpression,
                decision_output: output.clone(),
                evaluated_inputs: Vec::new(),
                matched_rules: Vec::new(),
                decision_key: 0,
                decision_version: 0,
            });
            Ok(output)
        }
        DecisionLogic::DecisionTable(table) => {
            eval_table(decision, table, ctx, evaluated, retained)
        }
        DecisionLogic::Unsupported(kind) => Err(EvaluationFailure {
            message: format!(
                "decision '{}' has an unsupported decision type '{}'",
                decision.id, kind
            ),
            failed_decision_id: decision.id.clone(),
        }),
    }
}

fn eval_table(
    decision: &Decision,
    table: &DecisionTable,
    ctx: &BTreeMap<String, Value>,
    evaluated: &mut Vec<EvaluatedDecision>,
    retained: &mut Retained,
) -> Result<Value, EvaluationFailure> {
    let fail = |message: String| EvaluationFailure {
        message,
        failed_decision_id: decision.id.clone(),
    };

    // 1. Evaluate the input expressions once.
    let mut evaluated_inputs = Vec::with_capacity(table.inputs.len());
    let mut input_values = Vec::with_capacity(table.inputs.len());
    for input in &table.inputs {
        let value = if input.expression.trim().is_empty() {
            Value::Null
        } else {
            feel::eval(&input.expression, ctx).map_err(|e| {
                fail(format!(
                    "failed to evaluate input expression '{}' of decision '{}': {}",
                    input.expression, decision.id, e.0
                ))
            })?
        };
        // The audit copy plus the matching copy.
        retained.charge(&value, 2, decision)?;
        evaluated_inputs.push(EvaluatedInput {
            input_id: input.id.clone(),
            input_name: input.label.clone(),
            input_value: value.clone(),
        });
        input_values.push(value);
    }

    // 2. Find matching rules and evaluate their outputs.
    let mut matched: Vec<RuleMatch> = Vec::new();
    for (rule_index, rule) in table.rules.iter().enumerate() {
        let mut all_match = true;
        for (col, entry) in rule.input_entries.iter().enumerate() {
            let input_value = input_values.get(col).unwrap_or(&Value::Null);
            let matches = unary_test_matches(entry, input_value, ctx)
                .map_err(|e| fail(format!("in decision '{}': {}", decision.id, e)))?;
            if !matches {
                all_match = false;
                break;
            }
        }
        if !all_match {
            continue;
        }

        // Evaluate this rule's output entries.
        let mut per_output = Vec::with_capacity(table.outputs.len());
        let mut evaluated_outputs = Vec::with_capacity(table.outputs.len());
        for (i, output) in table.outputs.iter().enumerate() {
            let text = rule.output_entries.get(i).map(String::as_str).unwrap_or("");
            let value = if text.trim().is_empty() {
                Value::Null
            } else {
                feel::eval(text, ctx).map_err(|e| {
                    fail(format!(
                        "failed to evaluate output entry '{}' of decision '{}': {}",
                        text, decision.id, e.0
                    ))
                })?
            };
            // The audit copy, the per-output copy and the row copy, charged
            // before any of them is made.
            retained.charge(&value, 3, decision)?;
            evaluated_outputs.push(EvaluatedOutput {
                output_id: output.id.clone(),
                output_name: output.name.clone(),
                output_value: value.clone(),
            });
            per_output.push(value);
        }

        // The copied rule id, output ids/names (audit) and row-map keys.
        let mut meta = rule.id.len() as u64;
        for output in &table.outputs {
            let key = output.name.as_ref().map_or(output.id.len(), String::len);
            meta = meta
                .saturating_add(output.id.len() as u64)
                .saturating_add(output.name.as_ref().map_or(0, String::len) as u64)
                .saturating_add(key as u64);
        }
        retained.charge_bytes(meta, decision)?;
        matched.push(RuleMatch {
            rule_id: rule.id.clone(),
            rule_index,
            row_output: row_value(&table.outputs, &per_output),
            per_output,
            evaluated_outputs,
        });
    }

    // 3. Apply the hit policy.
    let (output, selected) = apply_hit_policy(decision, table, &matched, &fail, retained)?;
    // The aggregated output, its audit copy and the context binding.
    retained.charge(&output, 3, decision)?;
    // The selected rules' audit clones.
    for &i in &selected {
        if let Some(m) = matched.get(i) {
            let mut bytes = m.rule_id.len() as u64;
            for o in &m.evaluated_outputs {
                bytes = bytes
                    .saturating_add(o.output_id.len() as u64)
                    .saturating_add(o.output_name.as_ref().map_or(0, String::len) as u64)
                    .saturating_add(o.output_value.approx_bytes());
            }
            retained.charge_bytes(bytes, decision)?;
        }
    }

    evaluated.push(EvaluatedDecision {
        decision_id: decision.id.clone(),
        decision_name: decision.name.clone(),
        decision_type: DecisionType::DecisionTable,
        decision_output: output.clone(),
        evaluated_inputs,
        matched_rules: selected
            .iter()
            .map(|&i| {
                let m = &matched[i];
                MatchedRule {
                    rule_id: m.rule_id.clone(),
                    rule_index: m.rule_index + 1,
                    evaluated_outputs: m.evaluated_outputs.clone(),
                }
            })
            .collect(),
        decision_key: 0,
        decision_version: 0,
    });

    Ok(output)
}

/// A rule that matched, with its evaluated outputs.
struct RuleMatch {
    rule_id: String,
    rule_index: usize,
    /// The rule's output value as a whole (scalar for single-output tables, a
    /// context for multi-output tables).
    row_output: Value,
    /// The evaluated value per output column (for aggregation / priority).
    per_output: Vec<Value>,
    evaluated_outputs: Vec<EvaluatedOutput>,
}

/// Builds a rule's output value: a scalar for a single-output table, or a context
/// keyed by output name for a multi-output table.
fn row_value(outputs: &[OutputClause], per_output: &[Value]) -> Value {
    if outputs.len() == 1 {
        per_output.first().cloned().unwrap_or(Value::Null)
    } else {
        let mut map = std::collections::BTreeMap::new();
        for (output, value) in outputs.iter().zip(per_output.iter()) {
            let key = output.name.clone().unwrap_or_else(|| output.id.clone());
            map.insert(key, value.clone());
        }
        Value::Map(map)
    }
}

/// Applies the hit policy, returning the decision-table output and the indices
/// (into `matched`) of the rules the policy selects, in result order.
fn apply_hit_policy(
    decision: &Decision,
    table: &DecisionTable,
    matched: &[RuleMatch],
    fail: &impl Fn(String) -> EvaluationFailure,
    retained: &mut Retained,
) -> Result<(Value, Vec<usize>), EvaluationFailure> {
    let all: Vec<usize> = (0..matched.len()).collect();
    match table.hit_policy {
        HitPolicy::Unique => {
            if matched.len() > 1 {
                return Err(fail(format!(
                    "hit policy UNIQUE requires at most one matching rule, but {} rules matched",
                    matched.len()
                )));
            }
            let output = matched
                .first()
                .map(|m| m.row_output.clone())
                .unwrap_or(Value::Null);
            Ok((output, all))
        }
        HitPolicy::First => {
            let output = matched
                .first()
                .map(|m| m.row_output.clone())
                .unwrap_or(Value::Null);
            let selected = if matched.is_empty() { vec![] } else { vec![0] };
            Ok((output, selected))
        }
        HitPolicy::Any => {
            if let Some(first) = matched.first() {
                for m in &matched[1..] {
                    if m.row_output != first.row_output {
                        return Err(fail(
                            "hit policy ANY requires all matching rules to produce the same output, \
                             but outputs differ"
                                .to_string(),
                        ));
                    }
                }
                Ok((first.row_output.clone(), vec![0]))
            } else {
                Ok((Value::Null, vec![]))
            }
        }
        HitPolicy::Priority => {
            let priorities = output_priorities(decision, &table.outputs, fail, retained)?;
            let keys = priority_keys(decision, matched, &priorities, fail)?;
            let best = (0..matched.len()).min_by(|&a, &b| keys[a].cmp(&keys[b]));
            let best = best.and_then(|i| matched.get(i).map(|m| (i, m)));
            match best {
                Some((i, m)) => Ok((m.row_output.clone(), vec![i])),
                None => Ok((Value::Null, vec![])),
            }
        }
        HitPolicy::Collect => match table.aggregation {
            None => Ok((
                Value::List(matched.iter().map(|m| m.row_output.clone()).collect()),
                all,
            )),
            Some(agg) => Ok((aggregate(agg, matched, fail)?, all)),
        },
        HitPolicy::RuleOrder => Ok((
            Value::List(matched.iter().map(|m| m.row_output.clone()).collect()),
            all,
        )),
        HitPolicy::OutputOrder => {
            let priorities = output_priorities(decision, &table.outputs, fail, retained)?;
            let keys = priority_keys(decision, matched, &priorities, fail)?;
            // Keys are computed once, so the sort itself only compares
            // `Vec<usize>` keys: charge its `n log n` comparisons of
            // `columns` entries each.
            let n = matched.len() as u64;
            let log = u64::from(u64::BITS - n.leading_zeros()).max(1);
            let cols = (table.outputs.len() as u64).max(1);
            crate::feel::charge_shared_steps(n.saturating_mul(log).saturating_mul(cols))
                .map_err(|e| fail(format!("in decision '{}': {}", decision.id, e.0)))?;
            let mut order: Vec<usize> = all;
            order.sort_by(|&a, &b| keys[a].cmp(&keys[b]));
            let list = Value::List(
                order
                    .iter()
                    .map(|&i| matched[i].row_output.clone())
                    .collect(),
            );
            Ok((list, order))
        }
    }
}

/// Applies a COLLECT aggregator to the matched rules' first output column.
fn aggregate(
    agg: Aggregation,
    matched: &[RuleMatch],
    fail: &impl Fn(String) -> EvaluationFailure,
) -> Result<Value, EvaluationFailure> {
    if agg == Aggregation::Count {
        return Ok(Value::Int(matched.len() as i64));
    }
    if matched.is_empty() {
        // SUM/MIN/MAX over no rows is null (Camunda semantics).
        return Ok(Value::Null);
    }
    let mut nums = Vec::with_capacity(matched.len());
    for m in matched {
        let v = m.per_output.first().unwrap_or(&Value::Null);
        match as_f64(v) {
            Some(n) => nums.push(n),
            None => {
                return Err(fail(format!(
                    "COLLECT aggregation requires numeric outputs, got {v:?}"
                )))
            }
        }
    }
    let result = match agg {
        Aggregation::Sum => nums.iter().sum(),
        Aggregation::Min => nums.iter().cloned().fold(f64::INFINITY, f64::min),
        Aggregation::Max => nums.iter().cloned().fold(f64::NEG_INFINITY, f64::max),
        Aggregation::Count => unreachable!(),
    };
    Ok(number_value(result))
}

/// The parsed `<outputValues>` of each output column, as [`Value`]s, defining
/// priority order (earlier = higher priority).
///
/// The lists are retained for the whole hit-policy pass, so they are charged
/// to the decision's retained-bytes budget (#2608). A value that fails to
/// evaluate keeps its old meaning (no priority), but a budget failure is
/// terminal and is propagated, never folded into that fallback.
fn output_priorities(
    decision: &Decision,
    outputs: &[OutputClause],
    fail: &impl Fn(String) -> EvaluationFailure,
    retained: &mut Retained,
) -> Result<Vec<Vec<Value>>, EvaluationFailure> {
    let mut all = Vec::with_capacity(outputs.len());
    for o in outputs {
        let mut list = Vec::with_capacity(o.output_values.len());
        for t in &o.output_values {
            let v = match feel::eval(t, &BTreeMap::new()) {
                Ok(v) => v,
                Err(e) if crate::feel::shared_budget_exhausted() => {
                    return Err(fail(format!("in decision '{}': {}", decision.id, e.0)));
                }
                Err(_) => Value::Null,
            };
            // Charged only under the #2608 stamp: an older stamp keeps the
            // previous release's (uncharged) priority lists.
            if crate::feel::env::shared_eval_budget() {
                retained.charge(&v, 1, decision)?;
            }
            list.push(v);
        }
        all.push(list);
    }
    Ok(all)
}

/// The priority key of every matched rule, computed once: per output
/// column, the index of the rule's value within that column's priority list
/// (lower = higher priority; unknown = last).
///
/// Each comparison is structural, so just before making it the work it can
/// do — the smaller operand's node count, which bounds `values_equal`'s scan —
/// is charged to the decision's shared step budget (#2608). The scan stops at
/// the first match, so only comparisons actually made are charged.
fn priority_keys(
    decision: &Decision,
    matched: &[RuleMatch],
    priorities: &[Vec<Value>],
    fail: &impl Fn(String) -> EvaluationFailure,
) -> Result<Vec<Vec<usize>>, EvaluationFailure> {
    let charge = |n: u64| {
        crate::feel::charge_shared_steps(n)
            .map_err(|e| fail(format!("in decision '{}': {}", decision.id, e.0)))
    };
    let sizes: Vec<Vec<u64>> = priorities
        .iter()
        .map(|list| list.iter().map(value_nodes).collect())
        .collect();
    let mut keys = Vec::with_capacity(matched.len());
    for m in matched {
        let mut key = Vec::with_capacity(m.per_output.len());
        for (col, value) in m.per_output.iter().enumerate() {
            let (Some(list), Some(list_sizes)) = (priorities.get(col), sizes.get(col)) else {
                key.push(usize::MAX);
                continue;
            };
            let own = value_nodes(value);
            // Charge each comparison just before making it, so a lookup that
            // stops at an early match pays only for the comparisons it made.
            let mut found = usize::MAX;
            for (i, (v, &s)) in list.iter().zip(list_sizes.iter()).enumerate() {
                charge(s.min(own))?;
                if values_equal(v, value) {
                    found = i;
                    break;
                }
            }
            key.push(found);
        }
        keys.push(key);
    }
    Ok(keys)
}

/// The work one structural equality against `v` can do: one per node (the
/// value itself plus every nested list item and map entry) plus every string
/// and map-key byte, since equality scans those bytes too. Iterative, so a
/// deep value cannot overflow the stack.
fn value_nodes(v: &Value) -> u64 {
    value_nodes_capped(v, u64::MAX)
}

/// [`value_nodes`], but stops walking once the count reaches `cap`, so
/// sizing a large operand against a small one visits at most `cap` nodes
/// (#2608). Returns a value `>= cap` when the walk was cut short.
fn value_nodes_capped(v: &Value, cap: u64) -> u64 {
    value_nodes_capped_work(v, cap).0
}

/// [`value_nodes_capped`] plus the number of references it queued, so a
/// test can pin that expansion work, not just the result, is bounded.
fn value_nodes_capped_work(v: &Value, cap: u64) -> (u64, u64) {
    let mut queued: u64 = 1;
    let bytes = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
    let mut count: u64 = 0;
    let mut stack = vec![v];
    while let Some(cur) = stack.pop() {
        if count >= cap {
            break;
        }
        count = count.saturating_add(1);
        // Every queued child costs at least one node, so queue no more than
        // the remaining budget: expansion work stays bounded by `cap`, not
        // by the container's width (#2608).
        // Already-queued children count too, so nested lists cannot enqueue
        // more references than the cap they are sized against.
        let pending = u64::try_from(stack.len()).unwrap_or(u64::MAX);
        let room = usize::try_from(cap.saturating_sub(count).saturating_sub(pending))
            .unwrap_or(usize::MAX);
        match cur {
            Value::Str(s) => count = count.saturating_add(bytes(s.len())),
            Value::List(items) => {
                for item in items.iter().take(room) {
                    queued = queued.saturating_add(1);
                    stack.push(item);
                }
            }
            Value::Map(m) => {
                for (k, item) in m.iter().take(room) {
                    count = count.saturating_add(bytes(k.len()));
                    queued = queued.saturating_add(1);
                    stack.push(item);
                }
            }
            _ => {}
        }
    }
    (count, queued)
}

/// `min(value_nodes(a), value_nodes(b))`, walking each operand only up to a
/// doubling bound, so the work is `O(min)` whichever side is large: neither a
/// huge input nor a huge evaluated expression value is ever fully scanned to
/// size a comparison against a small partner (#2608).
fn min_value_nodes(a: &Value, b: &Value) -> u64 {
    let mut cap: u64 = 1;
    loop {
        let na = value_nodes_capped(a, cap);
        let nb = value_nodes_capped(b, cap);
        if na < cap || nb < cap || cap == u64::MAX {
            return na.min(nb);
        }
        cap = cap.saturating_mul(2);
    }
}

/// Evaluates whether a decision-table input entry (a DMN unary test) matches the
/// input value.
fn unary_test_matches(
    entry: &str,
    input: &Value,
    ctx: &BTreeMap<String, Value>,
) -> Result<bool, String> {
    let t = entry.trim();
    // Trimmed whitespace is scanned but never lexed: charge it (#2608).
    charge_unlexed(entry.len().saturating_sub(t.len()))?;
    // An empty entry or `-` is irrelevant: it always matches.
    if t.is_empty() || t == "-" {
        return Ok(true);
    }

    // `not( … )` negates a positive unary-test list.
    if let Some(inner) = strip_not(t) {
        // The `not(` … `)` wrapper is scanned but never lexed (#2608).
        charge_unlexed(t.len().saturating_sub(inner.len()))?;
        return Ok(!positive_list_matches(inner, input, ctx)?);
    }

    positive_list_matches(t, input, ctx)
}

/// Matches a comma-separated positive unary-test list (the input satisfies it if
/// it satisfies *any* of the tests).
fn positive_list_matches(
    list: &str,
    input: &Value,
    ctx: &BTreeMap<String, Value>,
) -> Result<bool, String> {
    // The split copies the whole raw entry, so refuse one that cannot fit in
    // the shared source budget before copying it; the fragments are charged
    // as they are lexed (#2608).
    crate::feel::check_shared_source_headroom(list.len()).map_err(|e| e.0)?;
    // Splitting scans and copies the whole entry, but only the fragments
    // actually tested are lexed (and so charged). When an earlier fragment
    // matches, charge the skipped tail to the shared source budget, so the
    // split work is accounted cumulatively without double-charging (#2608).
    let fragments = split_top_level_commas(list);
    // The split trims each fragment and drops the commas: those bytes are
    // scanned and copied but never lexed, so charge them up front (#2608).
    let mut kept: usize = 0;
    for test in &fragments {
        kept = kept.saturating_add(test.len());
    }
    charge_unlexed(list.len().saturating_sub(kept))?;
    let mut tested: usize = 0;
    for test in &fragments {
        tested = tested.saturating_add(test.len());
        if subtest_matches(test, input, ctx)? {
            charge_unlexed(kept.saturating_sub(tested))?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// Charges `n` source bytes that were scanned or copied but will never be
/// lexed (and so are not charged by the lexer) to the shared source budget.
fn charge_unlexed(n: usize) -> Result<(), String> {
    crate::feel::charge_shared_source(u64::try_from(n).unwrap_or(u64::MAX)).map_err(|e| e.0)
}

fn subtest_matches(
    test: &str,
    input: &Value,
    ctx: &BTreeMap<String, Value>,
) -> Result<bool, String> {
    let t = test.trim();
    if t.is_empty() {
        return Ok(true);
    }

    // A test referencing the input marker `?` is a boolean expression.
    if contains_input_marker(t) {
        let expr = substitute_input_marker(t);
        return eval_bool_with_input(&expr, input, ctx);
    }

    // Comparison endpoints: `< e`, `<= e`, `> e`, `>= e`.
    for op in ["<=", ">=", "<", ">"] {
        if let Some(rest) = t.strip_prefix(op) {
            // Whitespace trimmed off the endpoint is never lexed (#2608).
            charge_unlexed(rest.len().saturating_sub(rest.trim().len()))?;
            let expr = format!("{INPUT_VAR} {op} ({})", rest.trim());
            return eval_bool_with_input(&expr, input, ctx);
        }
    }

    // Intervals: `[1..10]`, `(1..10)`, `]1..10[`, `[1..10)`, …
    if let Some((lo, lo_inc, hi, hi_inc)) = parse_interval(t) {
        let lo_op = if lo_inc { ">=" } else { ">" };
        let hi_op = if hi_inc { "<=" } else { "<" };
        // Only the endpoints are lexed; the brackets, `..` and the trimmed
        // whitespace are scanned but never lexed (#2608).
        charge_unlexed(t.len().saturating_sub(lo.len().saturating_add(hi.len())))?;
        let expr = format!("{INPUT_VAR} {lo_op} ({lo}) and {INPUT_VAR} {hi_op} ({hi})");
        return eval_bool_with_input(&expr, input, ctx);
    }

    // Otherwise it is a value expression: the input matches if it equals the value.
    let value = feel::eval(t, ctx).map_err(|e| e.0)?;
    // The comparison is structural: charge the work it can do (the smaller
    // operand's node count) to the shared step budget, as priority lookups
    // do (#2608). A no-op under older stamps.
    // Size the evaluated value first and walk the input only up to that
    // bound, so a huge input against many scalar rules is never fully
    // re-scanned per rule; skip sizing entirely under older stamps.
    if crate::feel::env::shared_eval_budget() {
        crate::feel::charge_shared_steps(min_value_nodes(input, &value)).map_err(|e| e.0)?;
    }
    Ok(values_equal(input, &value))
}

/// Evaluates a boolean FEEL expression with the input value bound to
/// [`INPUT_VAR`].
fn eval_bool_with_input(
    expr: &str,
    input: &Value,
    ctx: &BTreeMap<String, Value>,
) -> Result<bool, String> {
    let c = input_context(expr, input, ctx)?;
    feel::eval_bool(expr, &c).map_err(|e| e.0)
}

/// Builds the context [`eval_bool_with_input`] evaluates against.
///
/// Under the #2608 shared budget only the variables `expr` mentions
/// anywhere (conservatively, ignoring local bindings, so an outer name a
/// subscript reads numerically is never dropped) are copied (an unused large variable is never cloned once per
/// rule), and every copy made — those variables and the input — is charged
/// to the shared step budget before it is made. Older stamps keep the
/// previous whole-context copy.
fn input_context(
    expr: &str,
    input: &Value,
    ctx: &BTreeMap<String, Value>,
) -> Result<BTreeMap<String, Value>, String> {
    if !crate::feel::env::shared_eval_budget() {
        let mut c = ctx.clone();
        c.insert(INPUT_VAR.to_string(), input.clone());
        return Ok(c);
    }
    let mut c = BTreeMap::new();
    for name in feel::referenced_variables(expr) {
        if name == INPUT_VAR {
            continue;
        }
        if let Some(v) = ctx.get(&name) {
            crate::feel::charge_shared_steps(value_nodes_capped(
                v,
                crate::feel::shared_steps_remaining().saturating_add(1),
            ))
            .map_err(|e| e.0)?;
            c.insert(name, v.clone());
        }
    }
    crate::feel::charge_shared_steps(value_nodes_capped(
        input,
        crate::feel::shared_steps_remaining().saturating_add(1),
    ))
    .map_err(|e| e.0)?;
    c.insert(INPUT_VAR.to_string(), input.clone());
    Ok(c)
}

/// Strips a `not( … )` wrapper, returning its inner unary-test list.
fn strip_not(t: &str) -> Option<&str> {
    let rest = t.strip_prefix("not")?.trim_start();
    let inner = rest.strip_prefix('(')?.strip_suffix(')')?;
    Some(inner)
}

/// Parses an interval like `[1..10]` into `(low, low_inclusive, high,
/// high_inclusive)`. Returns `None` if `t` is not an interval.
fn parse_interval(t: &str) -> Option<(String, bool, String, bool)> {
    let bytes = t.as_bytes();
    let first = *bytes.first()?;
    let last = *bytes.last()?;
    let lo_inc = match first {
        b'[' => true,
        b'(' | b']' => false,
        _ => return None,
    };
    let hi_inc = match last {
        b']' => true,
        b')' | b'[' => false,
        _ => return None,
    };
    let inner = &t[1..t.len() - 1];
    let sep = inner.find("..")?;
    let lo = inner[..sep].trim().to_string();
    let hi = inner[sep + 2..].trim().to_string();
    if lo.is_empty() || hi.is_empty() {
        return None;
    }
    Some((lo, lo_inc, hi, hi_inc))
}

/// Whether `t` contains the DMN input marker `?` outside of a string literal.
fn contains_input_marker(t: &str) -> bool {
    let mut in_str = false;
    for c in t.chars() {
        match c {
            '"' => in_str = !in_str,
            '?' if !in_str => return true,
            _ => {}
        }
    }
    false
}

/// Replaces each unquoted `?` (the DMN input marker) with [`INPUT_VAR`].
fn substitute_input_marker(t: &str) -> String {
    let mut out = String::with_capacity(t.len());
    let mut in_str = false;
    for c in t.chars() {
        match c {
            '"' => {
                in_str = !in_str;
                out.push(c);
            }
            '?' if !in_str => out.push_str(INPUT_VAR),
            _ => out.push(c),
        }
    }
    out
}

/// Numeric-aware value equality (so `1` and `1.0` compare equal).
fn values_equal(a: &Value, b: &Value) -> bool {
    match (as_f64(a), as_f64(b)) {
        (Some(x), Some(y)) => x == y,
        _ => a == b,
    }
}

fn as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Double(d) => Some(*d),
        _ => None,
    }
}

/// Wraps an aggregation result as an [`Value::Int`] when it is whole, else a
/// [`Value::Double`].
fn number_value(n: f64) -> Value {
    if n.is_finite() && n.fract() == 0.0 && n.abs() < i64::MAX as f64 {
        Value::Int(n as i64)
    } else {
        Value::Double(n)
    }
}

#[cfg(test)]
mod value_nodes_capped_tests {
    use super::*;

    #[test]
    fn capped_walk_stops_at_cap_on_asymmetric_operands() {
        let big = Value::List((0..100_000).map(Value::Int).collect());
        assert_eq!(value_nodes_capped(&big, 1), 1);
        assert_eq!(value_nodes_capped(&big, 10), 10);
        assert_eq!(value_nodes_capped(&big, u64::MAX), value_nodes(&big));
        assert_eq!(value_nodes(&big), 100_001);
        let wide = Value::List(
            (0..100_000)
                .map(|_| Value::List(vec![Value::Int(0)]))
                .collect(),
        );
        assert_eq!(value_nodes_capped(&wide, 5), 5);
        // Symmetric sizing: either side may be the large one (#2608).
        let one = Value::Int(1);
        assert_eq!(min_value_nodes(&wide, &one), 1);
        assert_eq!(min_value_nodes(&one, &wide), 1);
        assert_eq!(min_value_nodes(&wide, &wide), value_nodes(&wide));
    }

    /// #2608 review: an input-entry comparison copies only the variables its
    /// expression references, so an unused large variable is never cloned
    /// once per rule, and the copies it does make are charged.
    #[test]
    fn input_context_copies_only_referenced_variables() {
        let mut ctx = BTreeMap::new();
        ctx.insert(
            "unused".to_string(),
            Value::List((0..100_000).map(Value::Int).collect()),
        );
        ctx.insert("limit".to_string(), Value::Int(5));
        let expr = format!("{INPUT_VAR} < (limit)");
        let c =
            crate::feel::with_shared_budget(|| input_context(&expr, &Value::Int(1), &ctx)).unwrap();
        assert!(!c.contains_key("unused"));
        assert_eq!(c.get("limit"), Some(&Value::Int(5)));
        assert_eq!(c.get(INPUT_VAR), Some(&Value::Int(1)));
    }

    /// #2608 adversarial review: deriving an input entry's free variables
    /// must not charge its source to the shared pool — the evaluation charges
    /// it once — so a table whose total source is just under the budget
    /// still evaluates.
    #[test]
    fn input_entry_source_is_charged_once_under_shared_budget() {
        let mut ctx = BTreeMap::new();
        ctx.insert("limit".to_string(), Value::Int(5));
        let expr = format!("{INPUT_VAR} < limit");
        let len = u64::try_from(expr.len()).unwrap();
        let r = crate::feel::with_shared_budget(|| {
            crate::feel::charge_shared_source(crate::feel::MAX_EVAL_ELEMENTS - len).unwrap();
            eval_bool_with_input(&expr, &Value::Int(1), &ctx)
        });
        assert_eq!(r, Ok(true));
    }

    /// #2608 review: a bare variable subscript (`orders[item]`) reads the
    /// outer `item` as a numeric index, so the copied context must keep every
    /// referenced name — a binding-aware "free variables" walk would drop it
    /// and turn the index into a filter.
    #[test]
    fn input_context_keeps_outer_names_used_as_subscripts() {
        let mut ctx = BTreeMap::new();
        ctx.insert("orders".to_string(), Value::List(vec![Value::Int(5)]));
        ctx.insert("item".to_string(), Value::Int(1));
        let expr = format!("{INPUT_VAR} > orders[item]");
        let r =
            crate::feel::with_shared_budget(|| eval_bool_with_input(&expr, &Value::Int(10), &ctx));
        assert_eq!(r, Ok(true));
    }

    /// Nested wide lists: queued children count against the cap, so the
    /// references enqueued stay within `cap + 1` (#2608 review).
    #[test]
    fn capped_walk_bounds_enqueued_references_for_nested_lists() {
        let mut v = Value::List((0..64).map(Value::Int).collect());
        for _ in 0..47 {
            let mut items: Vec<Value> = (0..63).map(Value::Int).collect();
            items.push(v);
            v = Value::List(items);
        }
        for cap in [1u64, 2, 8, 64, 1000] {
            let (count, queued) = value_nodes_capped_work(&v, cap);
            assert!(count >= cap.min(value_nodes(&v)));
            assert!(queued <= cap + 1, "cap {cap}: queued {queued}");
        }
    }
}
