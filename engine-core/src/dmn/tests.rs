use std::collections::BTreeMap;

use crate::dmn::model::{DecisionLogic, DecisionType, HitPolicy};
use crate::dmn::{evaluate, parse_dmn};
use crate::model::Value;

fn ctx(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// A decision requirements graph with a dependent decision, ported from Zeebe's
/// `drg-force-user.dmn` fixture.
const FORCE_USER: &str = r##"<?xml version="1.0" encoding="UTF-8"?>
<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="force_users" name="force_users" namespace="http://camunda.org/schema/1.0/dmn">
  <decision id="jedi_or_sith" name="Jedi or Sith">
    <decisionTable id="DecisionTable_14n3bxx">
      <input id="Input_1" label="Lightsaber color">
        <inputExpression id="InputExpression_1" typeRef="string">
          <text>lightsaberColor</text>
        </inputExpression>
      </input>
      <output id="Output_1" label="Jedi or Sith" name="jedi_or_sith" typeRef="string">
        <outputValues id="UnaryTests_0hj346a">
          <text>"Jedi","Sith"</text>
        </outputValues>
      </output>
      <rule id="r1"><inputEntry id="ie1"><text>"blue"</text></inputEntry><outputEntry id="oe1"><text>"Jedi"</text></outputEntry></rule>
      <rule id="r2"><inputEntry id="ie2"><text>"green"</text></inputEntry><outputEntry id="oe2"><text>"Jedi"</text></outputEntry></rule>
      <rule id="r3"><inputEntry id="ie3"><text>"red"</text></inputEntry><outputEntry id="oe3"><text>"Sith"</text></outputEntry></rule>
    </decisionTable>
  </decision>
  <decision id="force_user" name="Which force user?">
    <informationRequirement id="ir1">
      <requiredDecision href="#jedi_or_sith" />
    </informationRequirement>
    <decisionTable id="DecisionTable_07g94t1" hitPolicy="FIRST">
      <input id="InputClause_0qnqj25" label="Jedi or Sith">
        <inputExpression id="LiteralExpression_00lcyt5" typeRef="string"><text>jedi_or_sith</text></inputExpression>
      </input>
      <input id="InputClause_0k64hys" label="Body height">
        <inputExpression id="LiteralExpression_0ib6fnk" typeRef="number"><text>height</text></inputExpression>
      </input>
      <output id="OutputClause_0hhe1yo" label="Force user" name="force_user" typeRef="string" />
      <rule id="fr1"><inputEntry id="fie1"><text>"Jedi"</text></inputEntry><inputEntry id="fie1b"><text>&gt; 190</text></inputEntry><outputEntry id="foe1"><text>"Mace Windu"</text></outputEntry></rule>
      <rule id="fr2"><inputEntry id="fie2"><text>"Jedi"</text></inputEntry><inputEntry id="fie2b"><text>&gt; 180</text></inputEntry><outputEntry id="foe2"><text>"Obi-Wan Kenobi"</text></outputEntry></rule>
      <rule id="fr3"><inputEntry id="fie3"><text>"Jedi"</text></inputEntry><inputEntry id="fie3b"><text>&lt; 70</text></inputEntry><outputEntry id="foe3"><text>"Yoda"</text></outputEntry></rule>
      <rule id="fr4"><inputEntry id="fie4"><text>"Sith"</text></inputEntry><inputEntry id="fie4b"><text>&gt; 200</text></inputEntry><outputEntry id="foe4"><text>"Darth Vader"</text></outputEntry></rule>
      <rule id="fr5"><inputEntry id="fie5"><text>"Sith"</text></inputEntry><inputEntry id="fie5b"><text>&gt; 170</text></inputEntry><outputEntry id="foe5"><text>"Darth Sidius"</text></outputEntry></rule>
      <rule id="fr6"><inputEntry id="fie6"><text></text></inputEntry><inputEntry id="fie6b"><text></text></inputEntry><outputEntry id="foe6"><text>"unknown"</text></outputEntry></rule>
    </decisionTable>
  </decision>
</definitions>"##;

#[test]
fn parses_drg_structure() {
    let drg = parse_dmn(FORCE_USER).unwrap();
    assert_eq!(drg.id, "force_users");
    assert_eq!(drg.decisions.len(), 2);
    let force_user = drg.decision("force_user").unwrap();
    assert_eq!(
        force_user.required_decisions,
        vec!["jedi_or_sith".to_string()]
    );
    match &force_user.logic {
        DecisionLogic::DecisionTable(t) => {
            assert_eq!(t.hit_policy, HitPolicy::First);
            assert_eq!(t.inputs.len(), 2);
            assert_eq!(t.rules.len(), 6);
        }
        _ => panic!("expected a decision table"),
    }
}

#[test]
fn evaluates_single_decision() {
    let drg = parse_dmn(FORCE_USER).unwrap();
    let result = evaluate(
        &drg,
        "jedi_or_sith",
        &ctx(&[("lightsaberColor", Value::Str("red".into()))]),
    );
    assert!(!result.is_failure(), "{:?}", result.failure);
    assert_eq!(result.decision_output, Value::Str("Sith".into()));
}

#[test]
fn evaluates_required_decision_chain() {
    let drg = parse_dmn(FORCE_USER).unwrap();
    let result = evaluate(
        &drg,
        "force_user",
        &ctx(&[
            ("lightsaberColor", Value::Str("blue".into())),
            ("height", Value::Int(195)),
        ]),
    );
    assert!(!result.is_failure(), "{:?}", result.failure);
    // blue -> Jedi, height 195 > 190 -> first rule -> Mace Windu.
    assert_eq!(result.decision_output, Value::Str("Mace Windu".into()));
    // The required decision is evaluated first, the root last.
    assert_eq!(result.evaluated_decisions.len(), 2);
    assert_eq!(result.evaluated_decisions[0].decision_id, "jedi_or_sith");
    assert_eq!(result.evaluated_decisions[1].decision_id, "force_user");
    // Matched rule + evaluated inputs recorded for audit parity.
    let root = &result.evaluated_decisions[1];
    assert_eq!(root.decision_type, DecisionType::DecisionTable);
    assert_eq!(root.matched_rules.len(), 1);
    assert_eq!(root.matched_rules[0].rule_id, "fr1");
    assert_eq!(
        root.evaluated_inputs[0].input_value,
        Value::Str("Jedi".into())
    );
}

#[test]
fn first_hit_policy_takes_earliest_rule() {
    let drg = parse_dmn(FORCE_USER).unwrap();
    // Jedi at 185 matches both `> 180` (Obi-Wan) rule; FIRST wins that.
    let result = evaluate(
        &drg,
        "force_user",
        &ctx(&[
            ("lightsaberColor", Value::Str("green".into())),
            ("height", Value::Int(185)),
        ]),
    );
    assert_eq!(result.decision_output, Value::Str("Obi-Wan Kenobi".into()));
}

#[test]
fn empty_input_entry_matches_anything() {
    let drg = parse_dmn(FORCE_USER).unwrap();
    // A Jedi of height 100 matches no specific rule, falling to the catch-all.
    let result = evaluate(
        &drg,
        "force_user",
        &ctx(&[
            ("lightsaberColor", Value::Str("blue".into())),
            ("height", Value::Int(100)),
        ]),
    );
    assert_eq!(result.decision_output, Value::Str("unknown".into()));
}

fn single_input_table(hit_policy: &str, rules: &str, output_values: &str) -> String {
    format!(
        r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="d" name="d">
  <decision id="dec" name="dec">
    <decisionTable hitPolicy="{hit_policy}">
      <input id="i1"><inputExpression id="e1" typeRef="number"><text>score</text></inputExpression></input>
      <output id="o1" name="grade" typeRef="string">{output_values}</output>
      {rules}
    </decisionTable>
  </decision>
</definitions>"#
    )
}

fn rule(input: &str, output: &str) -> String {
    format!("<rule id=\"r\"><inputEntry id=\"ie\"><text>{input}</text></inputEntry><outputEntry id=\"oe\"><text>{output}</text></outputEntry></rule>")
}

#[test]
fn unique_hit_policy_rejects_overlap() {
    let rules = format!("{}{}", rule("&gt; 5", "\"a\""), rule("&gt; 1", "\"b\""));
    let drg = parse_dmn(&single_input_table("UNIQUE", &rules, "")).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    assert!(result.is_failure());
}

#[test]
fn collect_hit_policy_returns_list() {
    let rules = format!("{}{}", rule("&gt; 5", "\"a\""), rule("&gt; 1", "\"b\""));
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    assert_eq!(
        result.decision_output,
        Value::List(vec![Value::Str("a".into()), Value::Str("b".into())])
    );
}

#[test]
fn collect_sum_aggregates() {
    let numeric = r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="d" name="d">
  <decision id="dec" name="dec">
    <decisionTable hitPolicy="COLLECT" aggregation="SUM">
      <input id="i1"><inputExpression id="e1" typeRef="number"><text>score</text></inputExpression></input>
      <output id="o1" name="points" typeRef="number" />
      <rule id="r1"><inputEntry id="ie1"><text>&gt; 5</text></inputEntry><outputEntry id="oe1"><text>10</text></outputEntry></rule>
      <rule id="r2"><inputEntry id="ie2"><text>&gt; 1</text></inputEntry><outputEntry id="oe2"><text>5</text></outputEntry></rule>
    </decisionTable>
  </decision>
</definitions>"#;
    let drg = parse_dmn(numeric).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    assert_eq!(result.decision_output, Value::Int(15));
}

#[test]
fn priority_hit_policy_uses_output_order() {
    let rules = format!(
        "{}{}",
        rule("&gt; 5", "\"low\""),
        rule("&gt; 1", "\"high\"")
    );
    // Priority: "high" listed before "low" wins over both matches.
    let ov = "<outputValues id=\"ov\"><text>\"high\",\"low\"</text></outputValues>";
    let drg = parse_dmn(&single_input_table("PRIORITY", &rules, ov)).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    assert_eq!(result.decision_output, Value::Str("high".into()));
}

#[test]
fn comma_list_and_not_and_interval_tests() {
    let numeric = r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="d" name="d">
  <decision id="dec" name="dec">
    <decisionTable hitPolicy="COLLECT">
      <input id="i1"><inputExpression id="e1" typeRef="number"><text>n</text></inputExpression></input>
      <output id="o1" name="tag" typeRef="string" />
      <rule id="r1"><inputEntry id="ie1"><text>1,2,3</text></inputEntry><outputEntry id="oe1"><text>"small-set"</text></outputEntry></rule>
      <rule id="r2"><inputEntry id="ie2"><text>[1..10]</text></inputEntry><outputEntry id="oe2"><text>"in-range"</text></outputEntry></rule>
      <rule id="r3"><inputEntry id="ie3"><text>not(4,5)</text></inputEntry><outputEntry id="oe3"><text>"not-four-or-five"</text></outputEntry></rule>
    </decisionTable>
  </decision>
</definitions>"#;
    let drg = parse_dmn(numeric).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("n", Value::Int(2))]));
    assert_eq!(
        result.decision_output,
        Value::List(vec![
            Value::Str("small-set".into()),
            Value::Str("in-range".into()),
            Value::Str("not-four-or-five".into()),
        ])
    );
}

#[test]
fn multiple_outputs_produce_context() {
    let xml = r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="d" name="d">
  <decision id="dec" name="dec">
    <decisionTable>
      <input id="i1"><inputExpression id="e1" typeRef="string"><text>role</text></inputExpression></input>
      <output id="o1" name="greeting" typeRef="string" />
      <output id="o2" name="level" typeRef="number" />
      <rule id="r1"><inputEntry id="ie1"><text>"admin"</text></inputEntry>
        <outputEntry id="oe1"><text>"hi"</text></outputEntry><outputEntry id="oe2"><text>9</text></outputEntry></rule>
    </decisionTable>
  </decision>
</definitions>"#;
    let drg = parse_dmn(xml).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("role", Value::Str("admin".into()))]));
    let mut expected = std::collections::BTreeMap::new();
    expected.insert("greeting".to_string(), Value::Str("hi".into()));
    expected.insert("level".to_string(), Value::Int(9));
    assert_eq!(result.decision_output, Value::Map(expected));
}

#[test]
fn literal_expression_decision() {
    let xml = r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="d" name="d">
  <decision id="dec" name="dec">
    <variable name="total" />
    <literalExpression><text>a + b</text></literalExpression>
  </decision>
</definitions>"#;
    let drg = parse_dmn(xml).unwrap();
    let result = evaluate(
        &drg,
        "dec",
        &ctx(&[("a", Value::Int(2)), ("b", Value::Int(3))]),
    );
    assert_eq!(result.decision_output, Value::Int(5));
}

#[test]
fn unknown_decision_is_a_failure() {
    let drg = parse_dmn(FORCE_USER).unwrap();
    let result = evaluate(&drg, "does_not_exist", &ctx(&[]));
    assert!(result.is_failure());
    assert_eq!(result.failure.unwrap().failed_decision_id, "does_not_exist");
}

#[test]
fn non_dmn_document_is_rejected() {
    assert!(parse_dmn("<foo/>").is_err());
}

/// Defect class (#1305 review): every failed evaluation's audit trail must end
/// with the decision named by `failed_decision_id`, since the projection marks
/// the last evaluated decision FAILED.
fn assert_trail_ends_with_failed(result: &crate::dmn::model::DecisionEvaluationResult) {
    let failure = result.failure.as_ref().expect("evaluation must fail");
    let last = result
        .evaluated_decisions
        .last()
        .expect("a failed evaluation of an existing decision must audit it");
    assert_eq!(last.decision_id, failure.failed_decision_id);
    assert_eq!(last.decision_output, Value::Null);
}

fn literal(id: &str, requires: &[&str]) -> String {
    let reqs: String = requires
        .iter()
        .map(|r| format!(r##"<informationRequirement><requiredDecision href="#{r}" /></informationRequirement>"##))
        .collect();
    format!(
        r#"<decision id="{id}" name="{id}"><variable name="{id}" />{reqs}<literalExpression><text>1</text></literalExpression></decision>"#
    )
}

fn drg_of(decisions: &[String]) -> String {
    format!(
        r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="d" name="d">{}</definitions>"#,
        decisions.concat()
    )
}

#[test]
fn unresolved_requirement_after_successful_sibling_audits_the_requiring_decision() {
    let xml = drg_of(&[literal("ok", &[]), literal("top", &["ok", "missing"])]);
    let drg = parse_dmn(&xml).unwrap();
    let result = evaluate(&drg, "top", &ctx(&[]));
    assert_trail_ends_with_failed(&result);
    assert_eq!(result.failure.unwrap().failed_decision_id, "top");
}

#[test]
fn requirement_cycle_audits_the_failed_decision() {
    let xml = drg_of(&[literal("a", &["b"]), literal("b", &["a"])]);
    let drg = parse_dmn(&xml).unwrap();
    let result = evaluate(&drg, "a", &ctx(&[]));
    assert_trail_ends_with_failed(&result);
}

/// #2390: a COLLECT table wraps each rule output in a new list level, so a
/// rule output at the stored-depth limit would compose a decision output the
/// engine cannot store. The decision fails instead, auditing itself last.
#[test]
fn collect_aggregation_past_the_stored_depth_fails_the_decision() {
    let mut deep = Value::Int(1);
    for _ in 1..crate::model::MAX_STORED_VALUE_DEPTH {
        deep = Value::List(vec![deep]);
    }
    assert!(!deep.depth_exceeds(crate::model::MAX_STORED_VALUE_DEPTH));
    let drg = parse_dmn(&single_input_table("COLLECT", &rule("&gt; 5", "deep"), "")).unwrap();
    let result = evaluate(
        &drg,
        "dec",
        &ctx(&[("score", Value::Int(10)), ("deep", deep.clone())]),
    );
    assert!(result.is_failure(), "{:?}", result.decision_output);
    assert_eq!(result.evaluated_decisions.len(), 1);
    // One level shallower composes exactly to the limit and is accepted.
    let shallower = match deep {
        Value::List(mut v) => v.remove(0),
        _ => unreachable!(),
    };
    let result = evaluate(
        &drg,
        "dec",
        &ctx(&[("score", Value::Int(10)), ("deep", shallower)]),
    );
    assert!(!result.is_failure());
}

#[test]
fn decision_copies_are_charged_to_one_shared_budget() {
    // #2390: each FEEL expression gets a fresh budget, so the DMN layer's own
    // copies (audit trail, rule outputs, COLLECT aggregation) must be charged
    // to one budget shared across the decision evaluation. 100 matching rules
    // each returning a 1 MB input would otherwise retain over 300 MB.
    let rules: String = (0..100).map(|_| rule("&gt; 1", "big")).collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let big = Value::Str("x".repeat(1_000_000));
    let result = evaluate(
        &drg,
        "dec",
        &ctx(&[("score", Value::Int(10)), ("big", big.clone())]),
    );
    let failure = result.failure.expect("must exceed the retained budget");
    assert!(
        failure.message.contains("retained bytes"),
        "{}",
        failure.message
    );
    assert_eq!(failure.failed_decision_id, "dec");

    // A table well inside the budget still evaluates.
    let big = Value::Str("x".repeat(200_000));
    let rules: String = (0..2).map(|_| rule("&gt; 1", "big")).collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let result = evaluate(
        &drg,
        "dec",
        &ctx(&[("score", Value::Int(10)), ("big", big.clone())]),
    );
    assert!(result.failure.is_none());
    assert!(result.decision_output == Value::List(vec![big.clone(), big]));
}

/// #2390: a chain of required decisions built from sibling decisions recurses
/// once per link; under `Bounded` it is capped instead of exhausting the stack.
#[test]
fn long_requirement_chain_is_capped() {
    let depth = crate::dmn::eval::MAX_REQUIREMENT_DEPTH + 10;
    let mut decisions = String::new();
    for i in 0..depth {
        let req = if i + 1 < depth {
            format!(
                r##"<informationRequirement id="ir{i}"><requiredDecision href="#d{}" /></informationRequirement>"##,
                i + 1
            )
        } else {
            String::new()
        };
        decisions.push_str(&format!(
            r#"<decision id="d{i}" name="d{i}">{req}<literalExpression><text>1</text></literalExpression></decision>"#
        ));
    }
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="chain" name="chain" namespace="n">{decisions}</definitions>"#
    );
    let drg = parse_dmn(&xml).unwrap();
    let result = evaluate(&drg, "d0", &ctx(&[]));
    let failure = result.failure.expect("chain must be capped");
    assert!(
        failure.message.contains("requirement depth"),
        "{}",
        failure.message
    );
    // A chain within the cap evaluates.
    let ok = format!("d{}", depth - crate::dmn::eval::MAX_REQUIREMENT_DEPTH + 1);
    assert!(evaluate(&drg, &ok, &ctx(&[])).failure.is_none());
}

/// #2390: per-rule copies of output ids/names and row-map keys are charged,
/// so a COLLECT COUNT table with a huge output name cannot retain them free.
#[test]
fn large_output_metadata_is_charged_under_count() {
    let name = "n".repeat(100_000);
    let mut rules = String::new();
    for i in 0..200 {
        rules.push_str(&format!(
            r#"<rule id="r{i}"><inputEntry><text>&gt; 1</text></inputEntry><outputEntry><text>1</text></outputEntry><outputEntry><text>2</text></outputEntry></rule>"#
        ));
    }
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="m" name="m" namespace="n"><decision id="dec" name="dec"><decisionTable hitPolicy="COLLECT" aggregation="COUNT"><input id="i1"><inputExpression><text>score</text></inputExpression></input><output id="o1" name="{name}a"/><output id="o2" name="{name}b"/>{rules}</decisionTable></decision></definitions>"#
    );
    let drg = parse_dmn(&xml).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    let failure = result.failure.expect("metadata copies must be charged");
    assert!(
        failure.message.contains("retained bytes"),
        "{}",
        failure.message
    );
}

/// #2608: PRIORITY keeps every matched rule's outputs until it picks one, so
/// those outputs are charged to the retained budget like COLLECT's.
#[test]
fn priority_rule_outputs_are_charged() {
    let rules: String = (0..100).map(|_| rule("&gt; 1", "big")).collect();
    let ov = "<outputValues id=\"ov\"><text>\"a\"</text></outputValues>";
    let drg = parse_dmn(&single_input_table("PRIORITY", &rules, ov)).unwrap();
    let big = Value::Str("x".repeat(1_000_000));
    let result = evaluate(
        &drg,
        "dec",
        &ctx(&[("score", Value::Int(10)), ("big", big)]),
    );
    let failure = result.failure.expect("PRIORITY retention must be charged");
    assert!(
        failure.message.contains("retained bytes"),
        "{}",
        failure.message
    );
}

/// #2608: the evaluated `<outputValues>` priority lists are retained for the
/// whole hit-policy pass and must be charged too.
#[test]
fn priority_output_value_lists_are_charged() {
    // Compact numeric lists: each element allocates one FEEL element but
    // retains several bytes, so the lists exceed the retained-bytes budget
    // while staying under the shared allocation and step budgets. Only the
    // retention charge can reject them.
    let value = "for i in 1..100000 return i".to_string();
    let values: Vec<String> = (0..20).map(|_| value.clone()).collect();
    let ov = format!(
        "<outputValues id=\"ov\"><text>{}</text></outputValues>",
        values.join(",")
    );
    let drg = parse_dmn(&single_input_table(
        "PRIORITY",
        &rule("&gt; 1", "\"a\""),
        &ov,
    ))
    .unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    let failure = result.failure.expect("priority lists must be charged");
    assert!(
        failure.message.contains("retained bytes"),
        "{}",
        failure.message
    );
}

/// #2608: a priority value whose evaluation hits a budget limit fails the
/// decision even when the limit did not exhaust the shared counters — an
/// oversized source (refused before it is charged) and an allocation-budget
/// failure, or a parser nesting-depth failure — instead of falling back to a
/// null priority.
#[test]
fn priority_value_budget_failures_are_not_swallowed() {
    let oversized = format!("\"{}\"", "v".repeat(10_000_001));
    let allocation = format!(
        "string join(for i in 1..2000 return \"{}\")",
        "v".repeat(6_000)
    );
    // Nested past the parser's depth limit (#2608 review).
    let depth = format!("{}1{}", "(".repeat(200), ")".repeat(200));
    for (name, value) in [
        ("source", oversized),
        ("allocation", allocation),
        ("depth", depth),
    ] {
        for policy in ["PRIORITY", "OUTPUT ORDER"] {
            let ov = format!("<outputValues id=\"ov\"><text>{value}</text></outputValues>");
            let drg =
                parse_dmn(&single_input_table(policy, &rule("&gt; 1", "\"a\""), &ov)).unwrap();
            let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
            assert!(result.failure.is_some(), "{name}/{policy} was swallowed");
        }
    }
}

/// #2608: priority lookups compare values structurally, so a list priority
/// value costs a scan of its items, not one step. Lists sharing a long prefix
/// must be charged per node visited.
#[test]
fn structural_priority_comparisons_are_charged() {
    let prefix: Vec<String> = (0..99).map(|_| "0".to_string()).collect();
    let list = |last: usize| format!("[{},{last}]", prefix.join(","));
    let values: Vec<String> = (1..=2000).map(list).collect();
    let ov = format!(
        "<outputValues id=\"ov\"><text>{}</text></outputValues>",
        values.join(",")
    );
    let rules: String = (0..200).map(|_| rule("&gt; 1", &list(0))).collect();
    for policy in ["PRIORITY", "OUTPUT ORDER"] {
        let drg = parse_dmn(&single_input_table(policy, &rules, &ov)).unwrap();
        let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
        let failure = result
            .failure
            .unwrap_or_else(|| panic!("{policy}: structural comparisons must be charged"));
        assert!(failure.message.contains("steps"), "{}", failure.message);
    }
}

/// #2608: OUTPUT ORDER computes each rule's key once and sorts on them, so a
/// small table still orders its matches by priority.
#[test]
fn output_order_sorts_by_priority() {
    let rules = format!(
        "{}{}{}",
        rule("&gt; 1", "\"c\""),
        rule("&gt; 1", "\"a\""),
        rule("&gt; 1", "\"b\"")
    );
    let ov = "<outputValues id=\"ov\"><text>\"a\",\"b\",\"c\"</text></outputValues>";
    let drg = parse_dmn(&single_input_table("OUTPUT ORDER", &rules, ov)).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    assert_eq!(
        result.decision_output,
        Value::List(vec![
            Value::Str("a".into()),
            Value::Str("b".into()),
            Value::Str("c".into())
        ])
    );
}

/// #2608: a raw unary-test list is copied whole when split, so it must fit in
/// the source budget even when its first fragment already matches.
#[test]
fn raw_unary_test_list_is_bounded_before_splitting() {
    let entry = format!("10{}", ",1".repeat(5_000_001));
    let drg = parse_dmn(&single_input_table("COLLECT", &rule(&entry, "1"), "")).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    let failure = result.failure.expect("raw entry must be bounded");
    assert!(
        failure.message.contains("source bytes"),
        "{}",
        failure.message
    );
}

/// #2608: the `rules × values` comparisons PRIORITY makes are charged to the
/// decision's shared step budget.
#[test]
fn priority_comparisons_are_charged_to_the_step_budget() {
    let values: Vec<String> = (0..50_000).map(|i| format!("\"v{i}\"")).collect();
    let ov = format!(
        "<outputValues id=\"ov\"><text>{}</text></outputValues>",
        values.join(",")
    );
    let rules: String = (0..200).map(|_| rule("&gt; 1", "\"z\"")).collect();
    let drg = parse_dmn(&single_input_table("PRIORITY", &rules, &ov)).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    let failure = result
        .failure
        .expect("priority comparisons must be charged");
    assert!(failure.message.contains("steps"), "{}", failure.message);
}

/// #2608: a priority lookup stops at the first equal value, so only the
/// comparisons actually made are charged: rules whose value is the
/// highest-priority entry of a huge list stay cheap.
#[test]
fn priority_lookup_charges_only_comparisons_made() {
    let values: Vec<String> = (0..50_000).map(|i| format!("\"v{i}\"")).collect();
    let ov = format!(
        "<outputValues id=\"ov\"><text>{}</text></outputValues>",
        values.join(",")
    );
    let rules: String = (0..200).map(|_| rule("&gt; 1", "\"v0\"")).collect();
    for policy in ["PRIORITY", "OUTPUT ORDER"] {
        let drg = parse_dmn(&single_input_table(policy, &rules, &ov)).unwrap();
        let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
        assert!(result.failure.is_none(), "{policy}: {:?}", result.failure);
    }
}

/// #2608: every expression is lexed separately, so the raw source of all the
/// entries one evaluation lexes is charged cumulatively: many rules whose
/// entries each pass the per-expression source check still exceed it together.
#[test]
fn cumulative_expression_source_length_is_charged() {
    let entry = format!("\"{}\"", "y".repeat(110_000));
    let rules: String = (0..100).map(|_| rule(&entry, "1")).collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    let failure = result.failure.expect("cumulative source must be charged");
    assert!(
        failure.message.contains("source bytes"),
        "{}",
        failure.message
    );
}

/// #2608: each expression's source is charged to the shared pool exactly
/// once. Total source at ~60% of the budget must evaluate; a double charge
/// (once on lex, again on tokenize) would reject it.
#[test]
fn cumulative_source_under_the_budget_is_charged_once() {
    let entry = format!("\"{}\"", "y".repeat(110_000));
    let rules: String = (0..55).map(|_| rule(&entry, "1")).collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    assert!(
        result.failure.is_none(),
        "{:?}",
        result.failure.map(|f| f.message)
    );
}

/// #2608: computation is charged across all rules of one decision: each
/// output entry stays under the per-expression step budget, but together
/// they exceed it.
#[test]
fn cumulative_rule_computation_is_charged() {
    let rules: String = (0..20)
        .map(|_| rule("&gt; 1", "count(for i in 1..300000 return i)"))
        .collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let one = parse_dmn(&single_input_table(
        "COLLECT",
        &rule("&gt; 1", "count(for i in 1..300000 return i)"),
        "",
    ))
    .unwrap();
    // One rule alone is well inside the budget.
    assert!(evaluate(&one, "dec", &ctx(&[("score", Value::Int(10))]))
        .failure
        .is_none());
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    let failure = result.failure.expect("cumulative steps must be charged");
    assert!(failure.message.contains("steps"), "{}", failure.message);
}

/// #2608: equality scans string bytes, so strings sharing a long common
/// prefix must be charged per byte, not as one node.
#[test]
fn long_common_prefix_string_comparisons_are_charged() {
    let prefix = "x".repeat(2_000);
    let s = |i: usize| format!("\"{prefix}{i}\"");
    let values: Vec<String> = (1..=1000).map(s).collect();
    let ov = format!(
        "<outputValues id=\"ov\"><text>{}</text></outputValues>",
        values.join(",")
    );
    let rules: String = (0..200).map(|_| rule("&gt; 1", &s(0))).collect();
    for policy in ["PRIORITY", "OUTPUT ORDER"] {
        let drg = parse_dmn(&single_input_table(policy, &rules, &ov)).unwrap();
        let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
        let failure = result
            .failure
            .unwrap_or_else(|| panic!("{policy}: string byte comparisons must be charged"));
        assert!(failure.message.contains("steps"), "{}", failure.message);
    }
}

/// #2608: splitting scans and copies the whole raw entry, including tails
/// skipped because the first fragment matched, so that work is charged
/// cumulatively across rules.
#[test]
fn skipped_split_tails_are_charged_cumulatively() {
    let entry = format!("10,\"{}\"", "y".repeat(1_100_000));
    let rules: String = (0..10).map(|_| rule(&entry, "1")).collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
    let failure = result.failure.expect("split tails must be charged");
    assert!(
        failure.message.contains("source bytes"),
        "{}",
        failure.message
    );
}

/// #2608: whitespace trimmed off an entry or its fragments is scanned and
/// copied but never lexed, so it must still be charged to the shared source
/// budget — on both the matching and the non-matching path.
#[test]
fn trimmed_whitespace_is_charged_cumulatively() {
    let pad = " ".repeat(1_100_000);
    for (label, entry) in [
        ("outer match", format!("{pad}10{pad}")),
        ("fragment no-match", format!("11,{pad}12{pad}")),
        ("not wrapper", format!("not({pad}11{pad})")),
        ("comparison", format!("&lt;{pad}5")),
        ("interval", format!("[{pad}11..12{pad}]")),
    ] {
        let rules: String = (0..10).map(|_| rule(&entry, "1")).collect();
        let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
        let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
        let failure = result
            .failure
            .unwrap_or_else(|| panic!("{label}: trimmed whitespace must be charged"));
        assert!(
            failure.message.contains("source bytes"),
            "{label}: {}",
            failure.message
        );
    }
}

/// #2608 (#2650 review): a value-expression unary test compares the input
/// structurally, so that comparison is charged to the shared step budget:
/// many nonmatching rules against a huge list input must exhaust it.
#[test]
fn unary_value_comparisons_are_charged() {
    let big = |last: i64| {
        let mut items: Vec<Value> = (0..100_000).map(|_| Value::Int(0)).collect();
        items.push(Value::Int(last));
        Value::List(items)
    };
    let rules: String = (0..1000).map(|_| rule("other", "\"a\"")).collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let result = evaluate(&drg, "dec", &ctx(&[("score", big(1)), ("other", big(2))]));
    let failure = result
        .failure
        .expect("unary structural comparisons must be charged");
    assert!(failure.message.contains("steps"), "{}", failure.message);
}

/// #2608 (#2650 review): an outputValues expression whose result exceeds the
/// stored depth is a budget failure under the shared budget, never folded
/// into the "no priority" Null fallback.
#[test]
fn too_deep_output_value_fails_the_decision() {
    let deep = format!("{}1{}", "[".repeat(60), "]".repeat(60));
    let ov = format!("<outputValues id=\"ov\"><text>\"a\",{deep}</text></outputValues>");
    for policy in ["PRIORITY", "OUTPUT ORDER"] {
        let drg = parse_dmn(&single_input_table(policy, &rule("&gt; 1", "\"a\""), &ov)).unwrap();
        let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
        let failure = result
            .failure
            .unwrap_or_else(|| panic!("{policy}: depth failure must be terminal"));
        assert!(failure.message.contains("depth"), "{}", failure.message);
    }
}

/// #2608 (#2650 review): a builtin's own depth limit (`context put`'s key
/// path and result depth) is a budget failure too, so an outputValues entry
/// that trips it fails the decision instead of degrading to "no priority".
#[test]
fn builtin_depth_limit_in_output_value_fails_the_decision() {
    let path = vec!["\"k\""; 300].join(",");
    for expr in [
        format!("context put({{}}, [{path}], 1)"),
        // A suppressed nested index probe must not hide the exhaustion.
        format!("[][context put({{}}, [{path}], 1)]"),
        "[][context put({}, for i in 1..300 return \"k\", 1)]".to_string(),
    ] {
        let ov = format!("<outputValues id=\"ov\"><text>\"a\",{expr}</text></outputValues>");
        for policy in ["PRIORITY", "OUTPUT ORDER"] {
            let drg =
                parse_dmn(&single_input_table(policy, &rule("&gt; 1", "\"a\""), &ov)).unwrap();
            let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
            assert!(
                result.failure.is_some(),
                "{policy}: builtin depth failure in {expr} must be terminal"
            );
        }
    }
}

/// #2650 review: a regex resource-limit failure (replacement output past
/// `MAX_REPLACE_OUTPUT`) is terminal under the #2608 stamp, like the depth
/// limits, so PRIORITY / OUTPUT ORDER cannot succeed past it.
#[test]
fn regex_resource_limit_in_output_value_fails_the_decision() {
    let template = "$1".repeat(2001);
    // outputValues see no input variables, so build the 5,000-byte capture
    // inline.
    let big = "string join(for i in 1..5000 return \"x\")";
    for expr in [
        format!("replace({big}, \"(.+)\", \"{template}\")"),
        format!("[][replace({big}, \"(.+)\", \"{template}\")]"),
    ] {
        let ov = format!("<outputValues id=\"ov\"><text>\"a\",{expr}</text></outputValues>");
        for policy in ["PRIORITY", "OUTPUT ORDER"] {
            let drg =
                parse_dmn(&single_input_table(policy, &rule("&gt; 1", "\"a\""), &ov)).unwrap();
            let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
            assert!(
                result.failure.is_some(),
                "{policy}: regex resource limit in {expr} must be terminal"
            );
        }
    }
}

/// #2650 review: a resource-limit failure suppressed by a nested index probe
/// must stop the enclosing loop at once, not only fail the expression after
/// every iteration re-ran the over-limit work.
#[test]
fn suppressed_resource_limit_stops_the_enclosing_loop() {
    let template = "$1".repeat(2001);
    let big = "string join(for i in 1..5000 return \"x\")";
    let expr = format!("for i in 1..20 return [][replace({big}, \"(.+)\", \"{template}\")]");
    let ov = format!("<outputValues id=\"ov\"><text>\"a\",{expr}</text></outputValues>");
    for policy in ["PRIORITY", "OUTPUT ORDER"] {
        let drg = parse_dmn(&single_input_table(policy, &rule("&gt; 1", "\"a\""), &ov)).unwrap();
        let result = evaluate(&drg, "dec", &ctx(&[("score", Value::Int(10))]));
        let failure = format!("{:?}", result.failure);
        assert!(
            failure.contains("replacement output exceeds"),
            "{policy}: the first resource-limit error must propagate, got {failure}"
        );
    }
}

/// #2608: variable copies are charged to the shared element budget, so many
/// rules re-reading one large variable cannot copy unbounded data while
/// spending only a few shared steps — in outputs and in unary tests alike.
#[test]
fn repeated_variable_copies_share_the_element_budget() {
    let big = Value::List((0..100_000).map(Value::Int).collect());
    let cases = [
        (0..200)
            .map(|_| rule("&gt; 1", "count(big)"))
            .collect::<String>(),
        (0..200).map(|_| rule("big", "1")).collect::<String>(),
    ];
    for rules in cases {
        let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
        let result = evaluate(
            &drg,
            "dec",
            &ctx(&[("score", Value::Int(10)), ("big", big.clone())]),
        );
        let failure = result.failure.expect("cumulative copies must exhaust");
        assert!(
            failure.message.contains("allocated elements"),
            "{}",
            failure.message
        );
    }
    // A few reads stay within the budget.
    let rules: String = (0..3).map(|_| rule("&gt; 1", "count(big)")).collect();
    let drg = parse_dmn(&single_input_table("COLLECT", &rules, "")).unwrap();
    let result = evaluate(
        &drg,
        "dec",
        &ctx(&[("score", Value::Int(10)), ("big", big)]),
    );
    assert!(result.failure.is_none(), "{:?}", result.failure);
}
