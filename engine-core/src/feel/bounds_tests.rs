//! Total, bounded FEEL evaluation (#2301): depth limits, the evaluation
//! budget, lazy ranges and the bounded regex surface as typed errors, never a
//! stack overflow, abort or unbounded allocation.

use std::collections::BTreeMap;

use super::eval::{MAX_EVAL_DEPTH, MAX_EVAL_ELEMENTS, MAX_EVAL_STEPS};
use super::parser::MAX_NESTING_DEPTH;
use super::{eval, FeelError};
use crate::model::Value;

/// The stack a production worker thread gets; tests run the deepest accepted
/// inputs on it so "accepted" also means "fits".
const WORKER_STACK: usize = 2 * 1024 * 1024;

fn on_worker_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap()
}

fn run(expr: String) -> Result<Value, FeelError> {
    on_worker_stack(move || eval(&expr, &BTreeMap::new()))
}

fn err_of(expr: String) -> String {
    run(expr).unwrap_err().0
}

#[test]
fn deep_parenthesis_nesting_is_a_typed_parse_error() {
    let n = 100_000;
    let expr = format!("{}1{}", "(".repeat(n), ")".repeat(n));
    assert!(err_of(expr).contains("maximum depth"));
}

#[test]
fn long_operator_chain_is_a_typed_parse_error() {
    let expr = vec!["1"; 100_000].join(" + ");
    assert!(err_of(expr).contains("maximum depth"));
    let expr = format!("x{}", ".a".repeat(100_000));
    assert!(err_of(expr).contains("maximum depth"));
    let expr = format!("{}true", "not ".repeat(100_000).replace("not ", "-"));
    assert!(err_of(expr).contains("maximum depth"));
}

#[test]
fn deepest_accepted_nesting_evaluates_on_a_worker_stack() {
    // The deepest shapes the parser still accepts must also evaluate.
    let accepted = |shape: &dyn Fn(usize) -> String| {
        (1..=MAX_NESTING_DEPTH)
            .rev()
            .map(shape)
            .find(|e| {
                let e = e.clone();
                on_worker_stack(move || {
                    super::parser::parse(super::lexer::tokenize(&e).unwrap()).is_ok()
                })
            })
            .unwrap()
    };
    let shapes: [&dyn Fn(usize) -> String; 5] = [
        &|d| format!("{}1{}", "(".repeat(d), ")".repeat(d)),
        &|d| format!("{}1{}", "[".repeat(d), "]".repeat(d)),
        &|d| vec!["1"; d].join(" + "),
        &|d| format!("{}1", "-".repeat(d)),
        &|d| format!("{}1{}", "{a: ".repeat(d), "}".repeat(d)),
    ];
    for shape in shapes {
        let expr = accepted(shape);
        let shown = expr.chars().take(20).collect::<String>();
        // It evaluates on the worker stack; a result deeper than the engine
        // stores is then refused at the boundary as a typed error (#2390).
        match run(expr) {
            Ok(_) => {}
            Err(e) => assert!(
                e.0.contains("maximum stored depth"),
                "deepest accepted {shown}… failed: {}",
                e.0
            ),
        }
    }
}

#[test]
fn unbounded_recursion_through_a_function_is_a_typed_error() {
    // Runs on the recursion stack: the depth limit is sized against it, and
    // unoptimised frames on some hosts (macOS) overflow the 2 MiB worker stack.
    let e = std::thread::Builder::new()
        .stack_size(RECURSION_STACK)
        .spawn(|| {
            eval(
                "{f: function(g, n) g(g, n + 1), r: f(f, 0)}.r",
                &BTreeMap::new(),
            )
        })
        .unwrap()
        .join()
        .unwrap()
        .unwrap_err()
        .0;
    assert!(e.contains("maximum depth"), "{e}");
    const {
        assert!(MAX_EVAL_DEPTH > MAX_NESTING_DEPTH);
    }
}

#[test]
fn bounded_recursion_still_evaluates() {
    let expr =
        "{f: function(g, n) if n = 0 then 0 else 1 + g(g, n - 1), r: f(f, 20)}.r".to_string();
    assert_eq!(run(expr).unwrap(), Value::Int(20));
}

#[test]
fn huge_range_iteration_is_lazy_and_budgeted() {
    // Red before #2301: the range was materialized into a billion-element Vec.
    let e = err_of("for i in 1..1000000000 return i".to_string());
    assert!(e.contains("budget"), "{e}");
    let e = err_of("some i in 1..9223372036854775807 satisfies i < 0".to_string());
    assert!(e.contains("budget"), "{e}");
    // Ranges at the i64 edges terminate rather than overflow.
    let vars = BTreeMap::from([
        ("max".to_string(), Value::Int(i64::MAX)),
        ("max1".to_string(), Value::Int(i64::MAX - 1)),
        ("min".to_string(), Value::Int(i64::MIN)),
        ("min1".to_string(), Value::Int(i64::MIN + 1)),
    ]);
    let two = Value::List(vec![Value::Int(1), Value::Int(1)]);
    let up = on_worker_stack({
        let vars = vars.clone();
        move || eval("for i in max1..max return 1", &vars)
    });
    let down = on_worker_stack(move || eval("for i in min1..min return 1", &vars));
    assert_eq!(up.unwrap(), two);
    assert_eq!(down.unwrap(), two);
    assert_eq!(
        run("for i in 3..1 return i".to_string()).unwrap(),
        Value::List(vec![Value::Int(3), Value::Int(2), Value::Int(1)])
    );
}

#[test]
fn nested_iteration_exhausts_the_step_budget() {
    let e = err_of("for a in 1..5000, b in 1..5000 return 0".to_string());
    assert!(e.contains("budget"), "{e}");
    const {
        assert!(MAX_EVAL_STEPS < 5000 * 5000);
    }
}

#[test]
fn doubling_allocation_exhausts_the_element_budget() {
    let e = err_of(
        "{f: function(g, s, n) if n = 0 then s else g(g, s + s, n - 1), r: f(f, \"ab\", 60)}.r"
            .to_string(),
    );
    assert!(e.contains("allocated elements"), "{e}");
    let e = err_of(
        "{f: function(g, l, n) if n = 0 then l else g(g, concatenate(l, l), n - 1), r: count(f(f, [1], 60))}.r"
            .to_string(),
    );
    assert!(e.contains("allocated elements"), "{e}");
    const {
        assert!(MAX_EVAL_ELEMENTS < 1 << 60);
    }
}

#[test]
fn catastrophic_regex_is_bounded() {
    let input = "a".repeat(3_000);
    let expr = format!("matches(\"{input}c\", \"^(a|a)*b$\")");
    assert_eq!(run(expr).unwrap(), Value::Bool(false));
    let e = err_of("matches(\"a\", \"a{100000}\")".to_string());
    assert!(e.contains("invalid regex"), "{e}");
}

#[test]
fn parenthesised_postfix_chains_count_their_full_height() {
    // `((x.a…a).a…a)…`: each parenthesised level hides the height already
    // built; the parser must still count it (#2301 review).
    // Checked at the parser (deploy-time) layer, not only at evaluation.
    let parse_err = |e: String| {
        on_worker_stack(move || {
            super::parser::parse(super::lexer::tokenize(&e).unwrap())
                .unwrap_err()
                .0
        })
    };
    let mut expr = "x".to_string();
    for _ in 0..60 {
        expr = format!("({expr}){}", ".a".repeat(60));
    }
    assert!(parse_err(expr).contains("maximum depth"));
    // The same for an operator chain over a deep parenthesised prefix.
    let mut expr = "x".to_string();
    for _ in 0..60 {
        expr = format!("({expr}){}", " + 1".repeat(60));
    }
    assert!(parse_err(expr).contains("maximum depth"));
    // Shallow shapes are unaffected.
    assert!(run(format!("({}) + 1", vec!["1"; 50].join(" + "))).is_ok());
}

#[test]
fn long_flat_for_clause_list_is_a_typed_error() {
    for kw in ["for", "some", "every"] {
        let clauses = (0..5_000)
            .map(|i| format!("x{i} in [1]"))
            .collect::<Vec<_>>()
            .join(", ");
        let body = if kw == "for" {
            "return 0"
        } else {
            "satisfies true"
        };
        let expr = format!("{kw} {clauses} {body}");
        assert!(err_of(expr).contains("maximum depth"), "{kw}");
    }
}

#[test]
fn context_put_long_key_path_is_a_typed_error() {
    let err = err_of("context put({}, for i in 1..100000 return \"a\", 0)".to_string());
    assert!(err.contains("key path"), "{err}");
    assert!(run("context put({}, [\"a\", \"b\"], 1)".to_string()).is_ok());
}

#[test]
fn nested_value_doubling_exhausts_the_element_budget() {
    let mut entries = vec!["v0: [1]".to_string()];
    for i in 1..64 {
        entries.push(format!("v{i}: [v{p}, v{p}]", p = i - 1));
    }
    let err = err_of(format!("{{{}}}", entries.join(", ")));
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn quadratic_string_replacement_is_a_typed_error() {
    let s = "a".repeat(100_000);
    let mut vars = BTreeMap::new();
    vars.insert("s".to_string(), Value::Str(s));
    let r = on_worker_stack(move || eval("replace(s, \"a\", s)", &vars));
    // The template work is charged to the shared step budget, which fires
    // before the regex module's own output cap (covered in regex/tests.rs).
    let e = r.unwrap_err().0;
    assert!(e.contains("steps"), "{e}");
}

#[test]
fn nested_empty_repetition_compiles_quickly() {
    let r = run("matches(\"x\", \"(?:(?:(?:){1000}){1000}){1000}x\")".to_string());
    assert!(r.is_ok(), "{r:?}");
}

#[test]
fn chained_context_put_cannot_compose_an_unbounded_depth() {
    // #2301 review: each put of a 128-key path adds 128 levels.
    let mut entries = vec![
        "p: for i in 1..128 return \"a\"".to_string(),
        "c0: 0".to_string(),
    ];
    for i in 1..80 {
        entries.push(format!("c{i}: context put({{}}, p, c{})", i - 1));
    }
    let err = err_of(format!("{{{}}}", entries.join(", ")));
    assert!(err.contains("maximum depth"), "{err}");
    // The single-key overload is bounded the same way.
    let mut entries = vec!["c0: 0".to_string()];
    for i in 1..700 {
        entries.push(format!("c{i}: context put({{}}, \"a\", c{})", i - 1));
    }
    let err = err_of(format!("{{{}}}", entries.join(", ")));
    assert!(err.contains("maximum depth"), "{err}");
    assert!(run("context put({}, [\"a\", \"b\"], {c: [1]})".to_string()).is_ok());
}

#[test]
fn composed_list_nesting_is_bounded() {
    // The same class through plain list literals over references.
    let mut entries = vec!["v0: 0".to_string()];
    for i in 1..700 {
        entries.push(format!("v{i}: [v{}]", i - 1));
    }
    let err = err_of(format!("{{{}}}", entries.join(", ")));
    assert!(err.contains("maximum depth"), "{err}");
}

#[test]
fn range_endpoint_doubling_exhausts_the_element_budget() {
    let mut entries = vec!["r0: 1..2".to_string()];
    for i in 1..40 {
        entries.push(format!("r{i}: r{p}..r{p}", p = i - 1));
    }
    let err = err_of(format!("{{{}}}", entries.join(", ")));
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn repeated_reads_of_a_large_input_variable_are_charged() {
    let mut vars = BTreeMap::new();
    vars.insert("s".to_string(), Value::Str("a".repeat(100_000)));
    let r = on_worker_stack(move || eval("for i in 1..1000000 return s", &vars));
    assert!(r.unwrap_err().0.contains("allocated elements"));
}

#[test]
fn closure_captures_are_charged() {
    let err = err_of(
        "{a: for i in 1..100000 return 0, b: for i in 1..100000 return function() a}.b".to_string(),
    );
    assert!(err.contains("allocated elements"), "{err}");
    // Invoking a closure copies its captured frame too.
    let err = err_of(
        "{a: for i in 1..100000 return 0, f: function() 0, b: for i in 1..100000 return f()}.b"
            .to_string(),
    );
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn capturing_many_scalar_or_function_entries_is_charged() {
    // Each closure captures every earlier entry: N(N-1)/2 copied map slots
    // whose values are functions (no nested payload), so only charging each
    // copied root catches the quadratic growth.
    let entries: Vec<String> = (0..5000).map(|i| format!("f{i}: function() 0")).collect();
    let err = err_of(format!("{{{}}}", entries.join(", ")));
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn deep_right_hand_operands_count_toward_the_ast_height() {
    let parse_err = |e: String| {
        on_worker_stack(move || {
            super::parser::parse(super::lexer::tokenize(&e).unwrap())
                .unwrap_err()
                .0
        })
    };
    let expr = format!(
        "0 + {}1{}{}",
        "[".repeat(100),
        "]".repeat(100),
        " + 1".repeat(60)
    );
    assert!(parse_err(expr.clone()).contains("maximum depth"));
    assert!(crate::feel::exceeds_max_nesting_depth(&expr));
}

#[test]
fn repeated_large_string_literals_exhaust_the_element_budget() {
    let lit = "x".repeat(100_000);
    let e = err_of(format!("count(for i in 1..1000000 return \"{lit}\")"));
    assert!(e.contains("allocated elements"), "{e}");
}

#[test]
fn repeated_closures_share_their_parsed_body() {
    // Each closure shares the body via `Rc`, so a large-body closure per
    // iteration costs no AST copy; evaluation stays bounded.
    let lit = "x".repeat(100_000);
    let r = run(format!(
        "count(for i in 1..1000 return function() \"{lit}\")"
    ));
    assert!(r.is_ok(), "{r:?}");
}

#[test]
fn string_join_separator_amplification_is_preflighted() {
    let sep = "s".repeat(100_000);
    let e = err_of(format!(
        "string join(for i in 1..100000 return \"\", \"{sep}\")"
    ));
    assert!(e.contains("allocated elements"), "{e}");
}

/// Native stack an adversarial recursion may use before the deterministic
/// [`MAX_EVAL_DEPTH`] fires. Outcomes must not depend on native frame sizes
/// (replicas on different builds/targets must agree), so the depth limit is the
/// only guard and is sized for optimised builds: it must fit in half the
/// smallest shipped stack (the 1 MiB wasm32 default). Unoptimised (test) frames
/// are several times larger, so a debug run gets a correspondingly larger stack.
const RECURSION_STACK: usize = if cfg!(debug_assertions) {
    4 * 1024 * 1024
} else {
    512 * 1024
};

/// Every adversarial recursion/nesting shape must end in a typed depth/budget
/// error, never a native stack overflow, within [`RECURSION_STACK`].
#[test]
fn adversarial_recursion_is_a_typed_error_on_a_small_stack() {
    let shapes = [
        "{f: function(g, n) g(g, n + 1), r: f(f, 0)}.r".to_string(),
        "{f: function(g, n) 1 + g(g, n + 1), r: f(f, 0)}.r".to_string(),
        "{f: function(g, n) [g(g, n + 1)], r: f(f, 0)}.r".to_string(),
        "{f: function(g, n) {a: g(g, n + 1)}, r: f(f, 0)}.r".to_string(),
        "{f: function(g, n) for i in [1] return g(g, n + 1), r: f(f, 0)}.r".to_string(),
        "{f: function(g, n) string length(string(g(g, n + 1))), r: f(f, 0)}.r".to_string(),
        "{f: function(g, s) g(g, s + s), r: f(f, \"ab\")}.r".to_string(),
    ];
    for expr in shapes {
        let shown = expr.clone();
        let r = std::thread::Builder::new()
            .stack_size(RECURSION_STACK)
            .spawn(move || eval(&expr, &BTreeMap::new()))
            .unwrap()
            .join()
            .unwrap();
        let e = r.unwrap_err().0;
        assert!(
            e.contains("maximum depth of") || e.contains("budget"),
            "{shown}: {e}"
        );
    }
}

/// A deeply nested engine variable, built iteratively. Leaked by the callers:
/// its own recursive drop is not what these tests exercise.
fn deep_list_value(depth: usize) -> Value {
    let mut v = Value::Int(0);
    for _ in 0..depth {
        v = Value::List(vec![v]);
    }
    v
}

fn eval_with_deep_var(expr: &'static str) -> Result<Value, FeelError> {
    on_worker_stack(move || {
        let mut vars = BTreeMap::new();
        vars.insert("x".to_string(), deep_list_value(200_000));
        let r = eval(expr, &vars);
        std::mem::forget(vars);
        r
    })
}

#[test]
fn deeply_nested_variable_read_is_a_typed_error() {
    let err = eval_with_deep_var("x").unwrap_err().0;
    assert!(err.contains("maximum depth"), "{err}");
}

#[test]
fn deeply_nested_variable_as_callee_is_a_typed_error() {
    let err = eval_with_deep_var("x(1)").unwrap_err().0;
    assert!(err.contains("maximum depth"), "{err}");
}

#[test]
fn deeply_nested_variable_as_call_argument_is_a_typed_error() {
    let err = eval_with_deep_var("count(x)").unwrap_err().0;
    assert!(err.contains("maximum depth"), "{err}");
}

#[test]
fn long_lambda_parameter_names_exhaust_the_element_budget() {
    let name = "p".repeat(100_000);
    let err = err_of(format!("for i in 1..1000000 return function({name}) 0"));
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn long_context_keys_exhaust_the_element_budget() {
    let key = "k".repeat(100_000);
    let err = err_of(format!(
        "{{x: {{\"{key}\": 0}}, r: for i in 1..1000000 return x}}.r"
    ));
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn quadratic_list_builtins_exhaust_the_step_budget() {
    for f in ["mode", "distinct values", "duplicate values", "union"] {
        let err = err_of(format!("{f}(for i in 1..10000 return i)"));
        assert!(err.contains("steps"), "{f}: {err}");
    }
}

#[test]
fn replacement_template_processing_is_budgeted() {
    let mut vars = BTreeMap::new();
    vars.insert("s".to_string(), Value::Str("a".repeat(10_000)));
    vars.insert("t".to_string(), Value::Str("$9".repeat(5_000)));
    let r = on_worker_stack(move || eval("replace(s, \"a\", t)", &vars));
    let err = r.unwrap_err().0;
    assert!(err.contains("budget"), "{err}");
}

#[test]
fn budget_error_in_filter_index_is_not_suppressed() {
    // The index probe falls back to boolean filtering on an ordinary error,
    // but a budget error must propagate, not be retried per element (#2301).
    for expr in [
        "[1, 2][{f: function(g, n) g(g, n + 1), r: f(f, 0)}.r]",
        "[1][{f: function(g, n) g(g, n + 1), r: f(f, 0)}.r]",
    ] {
        let r = std::thread::Builder::new()
            .stack_size(RECURSION_STACK)
            .spawn(move || eval(expr, &BTreeMap::new()))
            .unwrap()
            .join()
            .unwrap();
        let e = r.unwrap_err().0;
        assert!(e.contains("exceeded"), "{expr}: {e}");
    }
}

#[test]
fn oversized_zone_id_is_rejected_at_parse() {
    use super::temporal::{Time, MAX_ZONE_ID_LEN};
    let ok = format!("10:00:00@{}", "Z".repeat(MAX_ZONE_ID_LEN));
    assert!(Time::parse(&ok).is_some());
    let long = format!("10:00:00@{}", "Z".repeat(MAX_ZONE_ID_LEN + 1));
    assert!(Time::parse(&long).is_none());
    assert!(Time::parse("10:00:00@").is_none());
}

#[test]
fn member_projection_allocations_are_charged() {
    // `L.<name>` over a list of secret sentinels builds one fresh reference
    // string per element; each must be charged, not just the list copy.
    let name = "n".repeat(200);
    let err = err_of(format!(
        "{{L: for i in 1..100000 return camunda.secrets, r: for j in 1..50 return count(L.{name})}}.r"
    ));
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn member_access_on_a_context_stays_within_budget() {
    // Moving an entry out of a context is not a copy: a single access of a
    // large entry still evaluates.
    let r = run("{a: for i in 1..100000 return i}.a[1]".to_string());
    assert_eq!(r.unwrap(), Value::Int(1));
}

/// Repeated regex calls share the evaluation's step budget instead of each
/// getting a fresh per-call allowance (#2301).
#[test]
fn repeated_regex_calls_exhaust_the_step_budget() {
    for builtin in [
        "matches(s, \"b\")",
        "replace(s, \"b\", \"c\")",
        "split(s, \"b\")",
        "extract(s, \"b\")",
    ] {
        let mut vars = BTreeMap::new();
        vars.insert("s".to_string(), Value::Str("a".repeat(50_000)));
        let expr = format!("count(for i in 1..100000 return {builtin})");
        let r = on_worker_stack(move || eval(&expr, &vars));
        let e = r.unwrap_err().0;
        assert!(e.contains("steps"), "{builtin}: {e}");
    }
}

/// Deep equality is charged one step per visited node to the shared budget
/// (#2301), so repeated deep comparisons cannot run uncharged.
#[test]
fn deep_equality_is_charged_per_visited_node() {
    use super::value::FeelVal;
    let leaf = |n: i64| FeelVal::List((0..n).map(FeelVal::Int).collect());
    let l = FeelVal::List(vec![leaf(1000), leaf(1000)]);
    let mut budget = eval::Budget::default();
    let before = budget.remaining_steps();
    assert!(eval::feel_eq(&l, &l.clone(), &mut budget).unwrap());
    // Root + 2 inner lists + 2000 leaves.
    assert_eq!(before - budget.remaining_steps(), 2003);
}

#[test]
fn function_equality_is_identity_not_a_deep_walk() {
    // Comparing two distinct lambdas must not walk their bodies and closures,
    // which the step budget cannot see (#2301): distinct instances are unequal,
    // the same instance is equal.
    let distinct = on_worker_stack(|| eval("(function(x) x) = (function(x) x)", &BTreeMap::new()));
    assert_eq!(distinct.unwrap(), Value::Bool(false));
    let same = on_worker_stack(|| eval("{f: function(x) x, r: f = f}.r", &BTreeMap::new()));
    assert_eq!(same.unwrap(), Value::Bool(true));
}

#[test]
fn zero_width_replacement_matches_java_semantics() {
    // java.util.regex: "abc".replaceAll("b*", "X") == "XaXXcX" (an empty match
    // right after a non-empty one is a match of its own).
    let r = on_worker_stack(|| eval("replace(\"abc\", \"b*\", \"X\")", &BTreeMap::new()));
    assert_eq!(r.unwrap(), Value::Str("XaXXcX".to_string()));
}

/// Range values nest arbitrary bound values; comparing them must walk the
/// bounds through the charged equality, not the derived `==` (#2301).
#[test]
fn range_equality_charges_its_bounds() {
    use super::value::{FeelVal, Range};
    let leaf = || FeelVal::List((0..1000).map(FeelVal::Int).collect());
    let rng = |inner: FeelVal| {
        FeelVal::Range(Box::new(Range {
            start: Some(inner),
            start_inclusive: true,
            end: Some(leaf()),
            end_inclusive: false,
        }))
    };
    let l = FeelVal::List(vec![rng(rng(leaf()))]);
    let mut budget = eval::Budget::default();
    let before = budget.remaining_steps();
    assert!(eval::feel_eq(&l, &l.clone(), &mut budget).unwrap());
    // List + 2 ranges + 3 bound lists of 1001 nodes each.
    assert_eq!(before - budget.remaining_steps(), 3006);
    let mut other = l.clone();
    if let FeelVal::List(v) = &mut other {
        if let Some(FeelVal::Range(r)) = v.first_mut() {
            r.end_inclusive = true;
        }
    }
    assert!(!eval::feel_eq(&l, &other, &mut eval::Budget::default()).unwrap());
}

/// Regex compilation is work too (#2301 review): compiling a large program
/// on every iteration must be charged to the step budget, not run free.
#[test]
fn repeated_regex_compilation_exhausts_the_step_budget() {
    let e = err_of("for i in 1..200 return matches(\"a\", \"(a{1000}){40}\")".to_string());
    assert!(e.contains("budget"), "{e}");
    // One compile of the same pattern is within budget.
    assert_eq!(
        run("matches(\"a\", \"(a{1000}){40}\")".to_string()).unwrap(),
        Value::Bool(false)
    );
}

/// A failed regex compilation is work too (#2301 review): an oversized
/// pattern swallowed by an empty-list filter probe must still be charged,
/// so repeating it cannot bypass the step budget.
#[test]
fn failed_regex_compilation_is_charged_even_when_suppressed() {
    for f in [
        "matches(\"a\", p)",
        "replace(\"a\", p, \"b\")",
        "split(\"a\", p)",
    ] {
        let e = err_of(format!(
            "{{p: \"(a{{1000}}){{1000}}\", r: for i in 1..200 return [][{f}]}}.r"
        ));
        assert!(e.contains("budget") || e.contains("steps"), "{f}: {e}");
    }
}

// --- #2390 budget audit: one adversarial test per gap closed. ---

/// Elapsed wall time of an evaluation, as a coarse guard that a pathological
/// input fails fast instead of running unbounded uncharged work.
#[allow(
    clippy::disallowed_methods,
    reason = "test-only wall-clock guard against quadratic parsing, not the apply path"
)]
fn timed(expr: &'static str, vars: BTreeMap<String, Value>) -> (Result<Value, FeelError>, u128) {
    on_worker_stack(move || {
        let t = std::time::Instant::now();
        let r = eval(expr, &vars);
        (r, t.elapsed().as_millis())
    })
}

#[test]
fn sort_comparator_arguments_are_charged_to_the_element_budget() {
    // Each comparison hands deep copies of both items to the lambda; those
    // copies must be charged, not only the ones the body happens to read.
    // 500 outer items keep input construction + copy (5M) under the 10M
    // budget, so only the comparator-argument charges can trip it.
    let mut vars = BTreeMap::new();
    vars.insert(
        "x".to_string(),
        Value::List((0..5_000).map(Value::Int).collect()),
    );
    let (r, _) = timed("sort(for i in 1..500 return x, function(a, b) true)", vars);
    let err = r.unwrap_err().0;
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn sort_with_a_non_total_order_never_panics() {
    // `sort_by` may panic on a comparator that is not a total order; FEEL
    // hands user comparators and mixed-type lists to it (#2390).
    let items: Vec<String> = (0..2000).map(|i| ((i * 7919) % 2000).to_string()).collect();
    let list = items.join(", ");
    for expr in [
        format!("sort([{list}], function(a, b) true)"),
        format!("sort([{list}], function(a, b) a < b or b > 1500)"),
        format!(
            "sort([{}])",
            (0..2000)
                .map(|i| if i % 2 == 0 {
                    i.to_string()
                } else {
                    format!("\"{i}\"")
                })
                .collect::<Vec<_>>()
                .join(", ")
        ),
    ] {
        let r = std::panic::catch_unwind(|| run(expr.clone()));
        assert!(r.is_ok(), "panicked: {expr}");
    }
}

#[test]
fn sort_default_comparisons_are_charged_to_the_step_budget() {
    let mut vars = BTreeMap::new();
    vars.insert("s".to_string(), Value::Str("a".repeat(2_000)));
    let (r, _) = timed("sort(for i in 1..1000 return s + string(i))", vars);
    let err = r.unwrap_err().0;
    assert!(err.contains("steps"), "{err}");
}

#[test]
fn time_offset_parsing_is_linear_in_the_input() {
    let mut vars = BTreeMap::new();
    vars.insert(
        "t".to_string(),
        Value::Str(format!("00:00:00{}", "-".repeat(1_000_000))),
    );
    let (r, ms) = timed("time(t)", vars.clone());
    assert!(matches!(r, Ok(Value::Null)) || r.is_err(), "{r:?}");
    assert!(ms < 500, "time() took {ms} ms");
    let (r, ms) = timed("date and time(\"2024-01-01T\" + t)", vars);
    assert!(matches!(r, Ok(Value::Null)) || r.is_err(), "{r:?}");
    assert!(ms < 500, "date and time() took {ms} ms");
}

#[test]
fn expression_source_is_charged_to_the_element_budget() {
    // Lexing and parsing run before the evaluation budget exists; the source
    // length must still be bounded by it.
    let expr = "1 ".repeat(MAX_EVAL_ELEMENTS as usize / 2 + 1);
    let err = err_of(expr);
    assert!(err.contains("allocated elements"), "{err}");
}

#[test]
fn repeated_median_sorting_exhausts_the_step_budget() {
    // #2390: `median` sorts, and its comparisons are charged like `sort`'s.
    let e = err_of(
        "{l: for j in 1..5000 return modulo(j * 7919, 5003), r: for i in 1..200 return median(l)}.r"
            .to_string(),
    );
    assert!(e.contains("budget"), "{e}");
    assert_eq!(
        run("median([5, 1, 4, 2, 3])".to_string()).unwrap(),
        Value::Int(3)
    );
}

#[test]
fn merge_sort_is_stable_and_ordered() {
    assert_eq!(
        run("sort([3, 1, 2, 1, 5, 4], function(a, b) a < b)".to_string()).unwrap(),
        run("[1, 1, 2, 3, 4, 5]".to_string()).unwrap()
    );
    assert_eq!(
        run(
            "sort([{k:1,v:\"a\"},{k:0,v:\"b\"},{k:1,v:\"c\"}], function(a, b) a.k < b.k).v"
                .to_string()
        )
        .unwrap(),
        run("[\"b\", \"a\", \"c\"]".to_string()).unwrap()
    );
}

#[test]
fn sort_input_copies_are_charged_even_without_comparisons() {
    // A singleton (or comparator-free) sort performs no comparisons, but the
    // builtin still deep-copies its input list: that copy must be charged
    // (#2390), or repeated singleton sorts of a large value go unaccounted.
    let mut vars = BTreeMap::new();
    vars.insert(
        "x".to_string(),
        Value::List((0..5_000).map(Value::Int).collect()),
    );
    for expr in [
        "for i in 1..1000 return sort([x], function(a, b) true)",
        "for i in 1..1000 return sort([x])",
    ] {
        let (r, _) = timed(expr, vars.clone());
        let Err(err) = r else {
            panic!("{expr}: expected the element budget to trip");
        };
        assert!(err.0.contains("allocated elements"), "{expr}: {}", err.0);
    }
}

#[test]
fn median_numeric_buffer_is_charged_before_allocation() {
    // #2390: `median` collects its items into a numeric buffer before
    // sorting. That buffer, not only the sort scratch, must be charged up
    // front, so a near-budget list trips the element budget before either
    // allocation (and before any comparison could trip the step budget).
    // The bound variable is itself charged once (n); old code then charged
    // only the scratch (2n < budget), the fix charges buffer + scratch (3n).
    let n = (MAX_EVAL_ELEMENTS as usize) / 4 + 1_000;
    let mut vars = BTreeMap::new();
    vars.insert(
        "x".to_string(),
        Value::List((0..n as i64).map(Value::Int).collect()),
    );
    let (r, _) = timed("median(x)", vars);
    let Err(err) = r else {
        panic!("expected the element budget to trip");
    };
    assert!(err.0.contains("allocated elements"), "{}", err.0);
}

#[test]
fn stddev_numeric_buffer_is_charged_before_allocation() {
    // #2390: like `median`, `stddev` collects a numeric buffer of n; the
    // bound variable is charged n, so charging the buffer too trips 2n.
    let n = (MAX_EVAL_ELEMENTS as usize) / 2 + 1_000;
    let mut vars = BTreeMap::new();
    vars.insert(
        "x".to_string(),
        Value::List((0..n as i64).map(Value::Int).collect()),
    );
    let (r, _) = timed("stddev(x)", vars);
    let Err(err) = r else {
        panic!("expected the element budget to trip");
    };
    assert!(err.0.contains("allocated elements"), "{}", err.0);
}

#[test]
fn mode_buffers_are_charged_before_allocation() {
    // #2390: `mode` allocates a numeric buffer (n) and a counts table (up to
    // n). All-equal values keep the quadratic scan cheap, so only the up-front
    // charge (var n + buffer n + counts n = 3n) can trip the budget.
    let n = (MAX_EVAL_ELEMENTS as usize) / 3 + 1_000;
    let mut vars = BTreeMap::new();
    vars.insert("x".to_string(), Value::List(vec![Value::Int(7); n]));
    let (r, _) = timed("mode(x)", vars);
    let Err(err) = r else {
        panic!("expected the element budget to trip");
    };
    assert!(err.0.contains("allocated elements"), "{}", err.0);
}

#[test]
fn context_merge_charges_copied_entries() {
    // #2390: `context merge` deep-copies every entry of every input context.
    // One entry holding a string of n bytes: the variable costs ~n, so only
    // charging the merged copy (another n) can trip the budget.
    let n = (MAX_EVAL_ELEMENTS as usize) / 2 + 1_000;
    let mut vars = BTreeMap::new();
    let mut m = BTreeMap::new();
    m.insert("k".to_string(), Value::Str("a".repeat(n)));
    vars.insert("x".to_string(), Value::Map(m));
    let (r, _) = timed("context merge(x)", vars);
    let Err(err) = r else {
        panic!("expected the element budget to trip");
    };
    assert!(err.0.contains("allocated elements"), "{}", err.0);
}

#[test]
fn apply_permutation_matches_gather_for_every_permutation_up_to_6() {
    // #2390: merge_sort's final phase permutes in place (no extra buffer
    // beyond the charged index scratch). Pin it exhaustively against the
    // obvious gather `out[k] = items[perm[k]]`.
    fn perms(n: usize) -> Vec<Vec<usize>> {
        if n == 0 {
            return vec![vec![]];
        }
        let mut out = Vec::new();
        for p in perms(n - 1) {
            for pos in 0..=p.len() {
                let mut q = p.clone();
                q.insert(pos, n - 1);
                out.push(q);
            }
        }
        out
    }
    for n in 0..=6 {
        for perm in perms(n) {
            let items: Vec<String> = (0..n).map(|i| format!("v{i}")).collect();
            let expected: Vec<String> = perm
                .iter()
                .map(|&i| items.get(i).cloned().unwrap())
                .collect();
            let mut got = items.clone();
            let mut scratch = perm.clone();
            super::builtins::apply_permutation(&mut got, &mut scratch);
            assert_eq!(got, expected, "perm {perm:?}");
        }
    }
}

#[test]
fn median_and_sort_reach_the_permutation_phase() {
    // The in-place permutation runs on every bounded sort; unsorted inputs
    // (odd and even length, duplicates) must still come out ordered.
    assert_eq!(
        run("median([9, 1, 8, 2, 7, 3])".to_string()).unwrap(),
        Value::Int(5)
    );
    assert_eq!(
        run("median([4.5, 1, 4.5, 2, 9])".to_string()).unwrap(),
        Value::Double(4.5)
    );
    assert_eq!(
        run("sort([5, 3, 9, 1, 3, 7, 0])".to_string()).unwrap(),
        run("[0, 1, 3, 3, 5, 7, 9]".to_string()).unwrap()
    );
}

#[test]
fn whitespace_padding_is_charged_with_the_source() {
    // #2390: the source bound applies to the raw expression, before the
    // marker/whitespace strip, so padding cannot smuggle an oversized input.
    let pad = " ".repeat(MAX_EVAL_ELEMENTS as usize + 1);
    for expr in [
        format!("{pad}1"),
        format!("=1{pad}"),
        format!("{pad}=1{pad}"),
    ] {
        let err = err_of(expr);
        assert!(err.contains("allocated elements"), "{err}");
    }
}

/// A fresh evaluation context over no variables, for driving builtins and
/// budget charges directly (#2604).
fn with_ctx<T>(f: impl FnOnce(&mut super::eval::Ctx) -> T) -> T {
    let base = BTreeMap::new();
    let mut ctx = super::eval::Ctx::new(&base);
    f(&mut ctx)
}

#[test]
fn mode_result_buffer_and_sort_scratch_are_charged() {
    // #2604: with all-distinct values every value is a mode, so `mode` also
    // allocates a modes buffer (n) and its merge-sort scratch (2n). Leave
    // room for the up-front 2n charge only: the modes charge must trip.
    use super::value::FeelVal;
    let n = 200usize;
    let items: Vec<FeelVal> = (0..n).rev().map(|i| FeelVal::num(i as f64)).collect();
    with_ctx(|ctx| {
        ctx.budget
            .charge(MAX_EVAL_ELEMENTS as usize - 2 * n - 10)
            .unwrap();
        let err =
            super::builtins::call("mode", vec![FeelVal::List(items.clone())], ctx).unwrap_err();
        assert!(err.0.contains("allocated elements"), "{}", err.0);
    });
    // With the budget available, the modes come back sorted ascending.
    with_ctx(|ctx| {
        let r = super::builtins::call("mode", vec![FeelVal::List(items)], ctx).unwrap();
        // Pin the exact charge: 2n up front + n modes + 2n sort scratch, so
        // dropping either buffer charge fails here.
        assert_eq!(ctx.budget.elements(), 5 * n as u64);
        let FeelVal::List(modes) = r else {
            panic!("expected a list");
        };
        let want: Vec<FeelVal> = (0..n).map(|i| FeelVal::num(i as f64)).collect();
        assert_eq!(modes, want);
    });
}

#[test]
fn mode_sort_comparisons_are_charged_after_counting() {
    // #2604: with all-distinct values the count scan costs exactly
    // 0 + 1 + .. + (n-1) steps, then the modes sort charges one step per
    // comparison. Leave exactly the counting cost: counting must succeed and
    // the sort's first comparison must trip the step budget.
    use super::value::FeelVal;
    let n = 200usize;
    let items: Vec<FeelVal> = (0..n).rev().map(|i| FeelVal::num(i as f64)).collect();
    let count_cost = n * (n - 1) / 2;
    with_ctx(|ctx| {
        ctx.budget
            .work(MAX_EVAL_STEPS as usize - count_cost)
            .unwrap();
        let err =
            super::builtins::call("mode", vec![FeelVal::List(items.clone())], ctx).unwrap_err();
        assert!(err.0.contains("steps"), "{}", err.0);
    });
    // Counting alone fits an exact budget: with one value repeated there is
    // a single mode, so no comparison runs. The extra item scans all n
    // entries, so the headroom is the count cost plus n.
    with_ctx(|ctx| {
        ctx.budget
            .work(MAX_EVAL_STEPS as usize - count_cost - n)
            .unwrap();
        let mut one = items.clone();
        one.push(FeelVal::num(0.0));
        assert!(super::builtins::call("mode", vec![FeelVal::List(one)], ctx).is_ok());
    });
}

#[test]
fn whitespace_padded_string_scans_are_charged() {
    // #2604: `trim`, `is blank` and `from json` scan their whole input even
    // when the result is a scalar or a short string. With the step budget
    // nearly spent, a padded input must trip it through the scan alone.
    use super::value::FeelVal;
    let padded = format!("{}1{}", " ".repeat(5_000), " ".repeat(5_000));
    for name in ["trim", "is blank", "from json"] {
        with_ctx(|ctx| {
            ctx.budget.work(MAX_EVAL_STEPS as usize - 1_000).unwrap();
            let err =
                super::builtins::call(name, vec![FeelVal::Str(padded.clone())], ctx).unwrap_err();
            assert!(err.0.contains("steps"), "{name}: {}", err.0);
        });
        // Unconstrained, the result is unchanged.
        with_ctx(|ctx| {
            super::builtins::call(name, vec![FeelVal::Str(padded.clone())], ctx).unwrap();
        });
    }
}

#[test]
fn from_json_char_buffer_is_charged_before_allocation() {
    // #2604: the decoder's char buffer is charged to the element budget.
    use super::value::FeelVal;
    let padded = format!("{}1", " ".repeat(10_000));
    with_ctx(|ctx| {
        ctx.budget
            .charge(MAX_EVAL_ELEMENTS as usize - 1_000)
            .unwrap();
        let err = super::builtins::call("from json", vec![FeelVal::Str(padded)], ctx).unwrap_err();
        assert!(err.0.contains("allocated elements"), "{}", err.0);
    });
}

#[test]
fn wide_shallow_value_walks_use_depth_bounded_scratch() {
    // #2604: charging a copy of a wide, shallow value walks it with one
    // frame per open nesting level, never a scratch entry per item.
    use super::value::FeelVal;
    let wide = FeelVal::List(vec![FeelVal::Int(1); 100_000]);
    let nested = FeelVal::List(vec![wide.clone(), FeelVal::Str("ab".into())]);
    with_ctx(|ctx| {
        ctx.budget.charge_copy(&nested).unwrap();
        // root slot + 2 outer items + 100_000 inner items + 2 string bytes
        assert_eq!(ctx.budget.elements(), 1 + 2 + 100_000 + 2);
        assert!(
            super::eval::last_walk_peak() <= 2,
            "{}",
            super::eval::last_walk_peak()
        );
    });
    let base = Value::List(vec![
        Value::List(vec![Value::Int(1); 100_000]),
        Value::Str("ab".into()),
    ]);
    with_ctx(|ctx| {
        ctx.budget.charge_base(&base).unwrap();
        assert_eq!(ctx.budget.elements(), 1 + 2 + 100_000 + 2);
        assert!(
            super::eval::last_walk_peak() <= 2,
            "{}",
            super::eval::last_walk_peak()
        );
    });
    assert_eq!(super::eval::value_depth_within(&nested, 8), Some(3));
    assert_eq!(super::eval::value_depth_within(&nested, 2), None);
}

#[test]
fn number_grouping_and_decimal_copies_are_charged() {
    // #2604: `number(s, grouping, decimal)` copies `s` once per replace and
    // then scans it for the parse; both must be charged so a large string
    // cannot be re-copied for free.
    use super::value::FeelVal;
    let big = format!("1{}", ",".repeat(5_000));
    let args = || {
        vec![
            FeelVal::Str(big.clone()),
            FeelVal::Str(",".into()),
            FeelVal::Str(";".into()),
        ]
    };
    with_ctx(|ctx| {
        ctx.budget
            .charge(MAX_EVAL_ELEMENTS as usize - 1_000)
            .unwrap();
        let err = super::builtins::call("number", args(), ctx).unwrap_err();
        assert!(err.0.contains("allocated elements"), "{}", err.0);
    });
    with_ctx(|ctx| {
        ctx.budget.work(MAX_EVAL_STEPS as usize - 1_000).unwrap();
        let err = super::builtins::call("number", args(), ctx).unwrap_err();
        assert!(err.0.contains("steps"), "{}", err.0);
    });
    with_ctx(|ctx| {
        let v = super::builtins::call("number", args(), ctx).unwrap();
        assert!(matches!(v, FeelVal::Int(1) | FeelVal::Double(_)), "{v:?}");
    });
}

#[test]
fn number_empty_decimal_separator_does_not_expand_uncharged() {
    // #2604: `replace("", ".")` would expand n bytes to 2n + 1; an empty
    // decimal separator must answer null without that allocation.
    use super::value::FeelVal;
    let big = "1".repeat(1_000);
    with_ctx(|ctx| {
        ctx.budget
            .charge(MAX_EVAL_ELEMENTS as usize - 1_500)
            .unwrap();
        let v = super::builtins::call(
            "number",
            vec![
                FeelVal::Str(big.clone()),
                FeelVal::Str(String::new()),
                FeelVal::Str(String::new()),
            ],
            ctx,
        )
        .unwrap();
        assert_eq!(v, FeelVal::Null);
        assert_eq!(ctx.budget.elements(), MAX_EVAL_ELEMENTS - 1_500);
    });
}

#[test]
fn number_decimal_only_replacement_is_charged() {
    // #2604: with an empty grouping separator only the decimal replacement
    // runs, so these cases guard its copy and scan charges independently of
    // the grouping replacement.
    use super::value::FeelVal;
    let big = format!("1;{}", "0".repeat(5_000));
    let args = || {
        vec![
            FeelVal::Str(big.clone()),
            FeelVal::Str(String::new()),
            FeelVal::Str(";".into()),
        ]
    };
    // The decimal copy (s.len() elements) must trip the element budget.
    with_ctx(|ctx| {
        ctx.budget
            .charge(MAX_EVAL_ELEMENTS as usize - 1_000)
            .unwrap();
        let err = super::builtins::call("number", args(), ctx).unwrap_err();
        assert!(err.0.contains("allocated elements"), "{}", err.0);
    });
    // Enough steps for the parse scan alone (s.len()), but not for the
    // extra replacement scan on top of it.
    with_ctx(|ctx| {
        ctx.budget
            .work(MAX_EVAL_STEPS as usize - (big.len() + big.len() / 2))
            .unwrap();
        let err = super::builtins::call("number", args(), ctx).unwrap_err();
        assert!(err.0.contains("steps"), "{}", err.0);
    });
    with_ctx(|ctx| {
        let v = super::builtins::call("number", args(), ctx).unwrap();
        assert_eq!(v, FeelVal::num(1.0));
    });
}

#[test]
fn legacy_error_precedence_depth_before_elements() {
    // #2604: the depth-bounded walkers must keep the original LIFO walk's
    // order, so a value that breaks both the depth and the element limit
    // reports the same (persisted) incident reason as before.
    use super::eval::MAX_VALUE_DEPTH;
    use super::value::FeelVal;
    let mut deep = FeelVal::num(0.0);
    for _ in 0..=MAX_VALUE_DEPTH {
        deep = FeelVal::List(vec![deep]);
    }
    let v = FeelVal::List(vec![FeelVal::Str("a".repeat(5_000)), deep]);
    with_ctx(|ctx| {
        ctx.budget
            .charge(MAX_EVAL_ELEMENTS as usize - 2_000)
            .unwrap();
        let err = ctx.budget.charge_copy(&v).unwrap_err();
        assert!(err.0.contains("maximum depth"), "{}", err.0);
    });
    let mut deep = Value::Int(0);
    for _ in 0..=MAX_VALUE_DEPTH {
        deep = Value::List(vec![deep]);
    }
    let v = Value::List(vec![Value::Str("a".repeat(5_000)), deep]);
    with_ctx(|ctx| {
        ctx.budget
            .charge(MAX_EVAL_ELEMENTS as usize - 2_000)
            .unwrap();
        let err = ctx.budget.charge_base(&v).unwrap_err();
        assert!(err.0.contains("maximum depth"), "{}", err.0);
    });
}
