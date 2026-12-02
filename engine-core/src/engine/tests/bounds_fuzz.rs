//! Class guard for #2301: **no FEEL input or BPMN model of bounded size
//! aborts, panics or runs without bound.** A deterministic, seeded fuzz over
//! (a) random FEEL token soups — the shapes that used to blow the stack,
//! back-track exponentially or materialise huge ranges — and (b) random small
//! process graphs of gateways and pass-through tasks wired with arbitrary
//! cycles. Every case must return (a value or a typed error, an incident or a
//! completion) on a production-sized worker stack, and every process command
//! must stay inside the activation budget.
//!
//! CI runs a small case count; raise it locally with
//! `BOUNDS_FUZZ_CASES=5000 cargo test --features serde --lib bounds_fuzz`.
use super::*;

/// The stack a production worker thread gets.
const WORKER_STACK: usize = 2 * 1024 * 1024;

#[allow(
    clippy::disallowed_methods,
    reason = "test-only knob for the fuzz case count; never on the apply path"
)]
fn cases() -> u64 {
    std::env::var("BOUNDS_FUZZ_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64)
}

/// SplitMix64, so every failure is reproducible from its case index.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

fn on_worker_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(f)
        .unwrap()
        .join()
        .expect("a bounded input must not panic or overflow the stack")
}

/// Tokens chosen to hit the historical failure modes: nesting, huge ranges,
/// extreme numbers, regex back-tracking, string growth and every builtin
/// family.
const FEEL_TOKENS: &[&str] = &[
    "(",
    ")",
    "[",
    "]",
    "{",
    "}",
    ",",
    ":",
    "..",
    "+",
    "-",
    "*",
    "/",
    "**",
    "=",
    "!=",
    "<",
    ">",
    "and",
    "or",
    "not(",
    "if",
    "then",
    "else",
    "for",
    "x",
    "in",
    "return",
    "some",
    "every",
    "satisfies",
    "1",
    "0",
    "-1",
    "9223372036854775807",
    "-9223372036854775808",
    "1e308",
    "\"a\"",
    "\"(a+)+$\"",
    "\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaab\"",
    "null",
    "true",
    "count(",
    "sum(",
    "product(",
    "string length(",
    "substring(",
    "matches(",
    "replace(",
    "split(",
    "string join(",
    "sublist(",
    "insert before(",
    "repeat(",
    "decimal(",
    "floor(",
    "modulo(",
    "abs(",
    "date(",
    "duration(",
    "\"P999999999Y\"",
    "now()",
    "range(",
    "sort(",
    "distinct values(",
    "flatten(",
    "concatenate(",
    "list contains(",
    "x.y",
    "function(",
    "@\"2026-01-01\"",
];

fn feel_soup(rng: &mut Rng) -> String {
    let len = 1 + rng.below(48);
    let mut out = String::new();
    for _ in 0..len {
        out.push_str(rng.pick(FEEL_TOKENS));
        out.push(' ');
    }
    out
}

#[test]
fn random_bounded_feel_never_aborts() {
    for case in 0..cases() {
        let mut rng = Rng(case);
        let exprs: Vec<String> = (0..16).map(|_| feel_soup(&mut rng)).collect();
        on_worker_stack(move || {
            for expr in exprs {
                // Any value or typed error is fine; a panic or overflow is not.
                let _ = crate::feel::eval(&expr, &BTreeMap::new());
            }
        });
    }
}

/// A random process of `n` inner nodes (exclusive / parallel / inclusive
/// gateways and pass-through manual tasks) wired with random flows, often
/// cyclic. Gateway conditions read `go`, so some graphs terminate and some
/// spin without a wait state.
fn random_process(rng: &mut Rng) -> String {
    const KINDS: &[&str] = &[
        "exclusiveGateway",
        "parallelGateway",
        "inclusiveGateway",
        "manualTask",
    ];
    let n = 2 + rng.below(5);
    let kinds: Vec<&str> = (0..n).map(|_| rng.pick(KINDS)).collect();
    let mut nodes = String::new();
    let mut flows = String::from(r#"<bpmn:sequenceFlow id="f_s" sourceRef="s" targetRef="n0" />"#);
    let mut flow_id = 0;
    for (i, kind) in kinds.iter().enumerate() {
        let outs = 1 + rng.below(3);
        let conditional = matches!(*kind, "exclusiveGateway" | "inclusiveGateway");
        let default = if conditional {
            format!(r#" default="f{flow_id}""#)
        } else {
            String::new()
        };
        nodes.push_str(&format!(r#"<bpmn:{kind} id="n{i}"{default} />"#));
        for o in 0..outs {
            // Mostly back into the graph (cycles), sometimes to the end.
            let target = if rng.below(4) == 0 {
                "e".to_string()
            } else {
                format!("n{}", rng.below(n))
            };
            let condition = if conditional && o > 0 {
                "<bpmn:conditionExpression>=go</bpmn:conditionExpression>"
            } else {
                ""
            };
            flows.push_str(&format!(
                r#"<bpmn:sequenceFlow id="f{flow_id}" sourceRef="n{i}" targetRef="{target}">{condition}</bpmn:sequenceFlow>"#
            ));
            flow_id += 1;
        }
    }
    format!(
        r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"><bpmn:process id="fuzz" isExecutable="true"><bpmn:startEvent id="s" />{nodes}<bpmn:endEvent id="e" />{flows}</bpmn:process></bpmn:definitions>"#
    )
}

/// Element activations in `events` that ran (were not parked by the
/// activation budget), per instance: every `ElementActivating` less every
/// `STEP_BUDGET_EXCEEDED` incident.
fn admitted_activations(events: &[Event]) -> BTreeMap<Key, i64> {
    let mut counts = BTreeMap::new();
    for e in events {
        match e {
            Event::ElementActivating { instance_key, .. } => {
                *counts.entry(*instance_key).or_insert(0) += 1;
            }
            Event::IncidentRaised {
                instance_key,
                kind: crate::state::IncidentKind::StepBudgetExceeded,
                ..
            } => *counts.entry(*instance_key).or_insert(0) -= 1,
            _ => {}
        }
    }
    counts
}

#[test]
fn random_bounded_models_never_abort_and_stay_in_budget() {
    const BUDGET: u32 = 200;
    for case in 0..cases() {
        let mut rng = Rng(case ^ 0xB0B0);
        let xml = random_process(&mut rng);
        let go = rng.below(2) == 0;
        on_worker_stack(move || {
            // Unsupported shapes may be refused at deploy: that is bounded too.
            let Ok(mut defs) = crate::bpmn::parse_bpmn(&xml) else {
                return;
            };
            let mut engine = Engine::new();
            engine.set_activation_budget_for_test(BUDGET);
            if engine
                .apply_command(Command::DeployProcess(defs.remove(0)))
                .is_err()
            {
                return;
            }
            let Ok(events) = engine.apply_command(Command::create_instance_with(
                "fuzz",
                vars(&[("go", Value::Bool(go))]),
            )) else {
                return;
            };
            for (instance, count) in admitted_activations(&events) {
                assert!(
                    count <= i64::from(BUDGET),
                    "case {case}: instance {instance} ran {count} activations\n{xml}"
                );
            }
        });
    }
}
