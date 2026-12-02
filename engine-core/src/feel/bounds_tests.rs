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
        assert!(run(expr).is_ok(), "deepest accepted {shown}… failed");
    }
}

#[test]
fn unbounded_recursion_through_a_function_is_a_typed_error() {
    let expr = "{f: function(g, n) g(g, n + 1), r: f(f, 0)}.r".to_string();
    let e = err_of(expr);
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
