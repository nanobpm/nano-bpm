//! A FEEL expression evaluator targeting parity with Zeebe's feel-scala engine.
//!
//! FEEL (Friendly Enough Expression Language) is an OMG DMN standard, so this
//! module keeps the standard name rather than renaming it. It is signed for
//! **Philipp Ossler** (`saig0`), creator and architect of Camunda's `feel-scala`
//! engine — the reference this implementation targets parity with. Nano's
//! subsystems are named for the engineers whose work inspired them; artists sign
//! their work.
//!
//! Camunda/Zeebe express sequence-flow conditions, service-task job types and
//! message correlation keys as FEEL expressions (marked by a leading `=`). This
//! module evaluates them against a variable context, producing an engine
//! [`Value`]. It is deliberately dependency-free (no regex crate, no `chrono`,
//! no external crates) so `engine-core` keeps compiling for every target,
//! including `wasm32-unknown-unknown`.
//!
//! ## Supported surface
//! * Literals: `null`, booleans, numbers, strings, lists `[…]`, contexts
//!   `{a: 1}`, ranges/intervals `[1..10]`, and temporal `@"…"` literals.
//! * Operators: arithmetic (`+ - * / **`, including temporal arithmetic),
//!   comparison (`= != < <= > >=` across numbers, strings and temporals),
//!   `and`/`or`/`not` (three-valued), `between … and …`, `… in …`,
//!   `… instance of …`.
//! * Expressions: `if … then … else …`, `for … in … return …`,
//!   `some/every … in … satisfies …`, path access `a.b`, list filters/indices
//!   `list[…]`, function definitions `function(x) …` and invocation
//!   (positional or named arguments).
//! * The feel-scala builtin library (string/list/numeric/boolean/context/
//!   temporal/range functions) plus the Camunda extensions, in [`builtins`].
//!
//! Temporal, range and function values render to their canonical FEEL string at
//! the API boundary (see [`value::FeelVal::into_value`]).

mod ast;
mod builtins;
pub(crate) mod env;
mod error;
mod eval;
pub(crate) use eval::{
    charge_shared_source, charge_shared_steps, check_shared_source_headroom,
    shared_budget_exhausted, shared_steps_remaining, with_shared_budget, MAX_EVAL_ELEMENTS,
};
mod lexer;
mod parser;
mod regex;
pub(crate) mod temporal;
mod value;

#[cfg(test)]
mod bounds_tests;

use std::collections::{BTreeMap, BTreeSet};

pub(crate) use env::bounded;
pub use env::{current_env, with_env, with_host_env, EvalEnv};
pub use error::FeelError;

use crate::model::Value;

/// Evaluates a FEEL expression against `ctx`, returning the resulting [`Value`].
///
/// A single leading `=` (the Zeebe FEEL marker) is stripped so callers can pass
/// the raw model attribute (`=amount > 10`, `=jobType`) directly.
pub fn eval(expr: &str, ctx: &BTreeMap<String, Value>) -> Result<Value, FeelError> {
    evaluate(expr, ctx)?.into_stored_value()
}

/// Evaluates a FEEL expression, returning the [`Value`] **and** the Zeebe
/// `ResultType` name of the *native* FEEL result. [`eval`] renders temporal
/// values to strings at the API boundary, so a caller type-checking the result
/// (e.g. "must be a STRING") must use this kind, not the rendered `Value`'s
/// shape — otherwise `=date("2024-01-15")` would pass as a STRING (#1399).
pub(crate) fn eval_typed(
    expr: &str,
    ctx: &BTreeMap<String, Value>,
) -> Result<(Value, &'static str, Vec<&'static str>), FeelError> {
    let v = evaluate(expr, ctx)?;
    let kind = feel_kind(&v);
    // Native kinds of a list result's items, captured before conversion:
    // temporal items render to `Value::Str` and would otherwise be
    // indistinguishable from genuine `STRING` items.
    let item_kinds = match &v {
        value::FeelVal::List(items) => items.iter().map(feel_kind).collect(),
        _ => Vec::new(),
    };
    Ok((v.into_stored_value()?, kind, item_kinds))
}

/// The Zeebe `ResultType` name of a native FEEL value.
fn feel_kind(v: &value::FeelVal) -> &'static str {
    match v {
        value::FeelVal::Null => "NULL",
        value::FeelVal::Bool(_) => "BOOLEAN",
        value::FeelVal::Int(_) | value::FeelVal::Double(_) => "NUMBER",
        value::FeelVal::Str(_) => "STRING",
        value::FeelVal::List(_) => "ARRAY",
        value::FeelVal::Context(_) => "OBJECT",
        value::FeelVal::Date(_) => "DATE",
        value::FeelVal::Time(_) => "TIME",
        value::FeelVal::DateTime(_) => "DATE_TIME",
        value::FeelVal::YmDur(_) => "PERIOD",
        value::FeelVal::DtDur(_) => "DURATION",
        value::FeelVal::Range(_) | value::FeelVal::Function(_) => "UNKNOWN",
    }
}

/// Evaluates a FEEL expression expecting a string result (job type, correlation
/// key). Strings pass through; numbers/booleans/temporals use their natural FEEL
/// rendering; `null` and structured values are an error.
pub fn eval_string(expr: &str, ctx: &BTreeMap<String, Value>) -> Result<String, FeelError> {
    let v = evaluate(expr, ctx)?;
    if matches!(v, value::FeelVal::Null) {
        return Err(FeelError(
            "expected a string-like result, got null".to_string(),
        ));
    }
    v.to_feel_string().ok_or_else(|| {
        FeelError(format!(
            "expected a string-like result, got {}",
            v.type_name()
        ))
    })
}

/// Evaluates a FEEL expression expecting a boolean result (a sequence-flow
/// condition). A non-boolean result is an error.
pub fn eval_bool(expr: &str, ctx: &BTreeMap<String, Value>) -> Result<bool, FeelError> {
    match evaluate(expr, ctx)? {
        value::FeelVal::Bool(b) => Ok(b),
        other => Err(FeelError(format!(
            "expected a boolean result, got {}",
            other.type_name()
        ))),
    }
}

/// The set of top-level variable names a FEEL expression references.
///
/// Used to decide which variable changes should re-evaluate a conditional
/// event's condition, matching Zeebe's expression-based dependency derivation: a
/// member or index access (`x.y`, `x[i]`) depends on the *root* variable `x`, so
/// `x.value > 1` yields `{x}`. Returns an empty set if the expression cannot be
/// parsed — the caller then treats the condition as having no known dependency
/// (and may re-evaluate conservatively).
pub fn referenced_variables(expr: &str) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    if let Ok(tokens) = lex_for_analysis(expr) {
        if let Ok(node) = parser::parse(tokens) {
            collect_vars(&node, &mut out);
        }
    }
    out
}

/// The root variable of an expression that is *just* a variable or a nested
/// property of one (`result`, `=a.b.c` → `a`); `None` for anything else
/// (literals, calls, index access, operators) or an unparseable expression.
///
/// Zeebe seeds a multi-instance `outputElement` of this shape as a local null
/// variable of each inner instance, so the child's writes stay in its own scope
/// (#1518).
pub fn variable_reference_root(expr: &str) -> Option<String> {
    fn root(node: &ast::Node) -> Option<&str> {
        match node {
            ast::Node::Var(name) => Some(name),
            ast::Node::Member(base, _) => root(base),
            _ => None,
        }
    }
    let node = parser::parse(lex(expr).ok()?).ok()?;
    root(&node).map(str::to_owned)
}

/// The prefix of a Camunda secret reference path: `camunda.secrets.<name>`.
pub const SECRET_REFERENCE_PREFIX: &str = "camunda.secrets.";

/// The secret name of a `camunda.secrets.<name>` reference string (the value a
/// `SECRET_REFERENCE` cluster variable carries, or the text a trusted reference
/// evaluates to); `None` when `s` is not exactly that shape.
pub fn secret_reference_name(s: &str) -> Option<&str> {
    let name = s.strip_prefix(SECRET_REFERENCE_PREFIX)?;
    if name.is_empty() {
        None
    } else {
        Some(name)
    }
}

/// The secret names of the literal `camunda.secrets.<name>` paths an expression
/// uses directly (`=camunda.secrets.token` → `{token}`). Per Camunda 8.10
/// `referencedSecrets` semantics a literal reference in the expression is a
/// TRUSTED source; a reference string arriving via a request-body variable or a
/// JSON-kind cluster variable is not (the caller distinguishes those — this
/// helper only sees the expression text). An unparseable expression yields an
/// empty set.
pub fn literal_secret_references(expr: &str) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    if let Ok(tokens) = lex_for_analysis(expr) {
        if let Ok(node) = parser::parse(tokens) {
            collect_secret_paths(&node, &mut out);
        }
    }
    out
}

/// Walks a FEEL AST collecting the secret name of every maximal
/// `Var/Member` chain that spells `camunda.secrets.<name>`. The helper returns
/// the chain a `Var`/`Member` subtree spells (e.g. `["camunda", "secrets",
/// "token"]`); the caller records `<name>` only when the chain is EXACTLY
/// `camunda.secrets.<name>` and is not extended further (`camunda.secrets.a.b`
/// is not a reference to `a`). Any non-chain node recurses with a fresh
/// accumulator, so `camunda.secrets.x + 1` still finds `x` while
/// `f(camunda.secrets)` does not (the chain is not a full reference).
fn collect_secret_paths(node: &ast::Node, out: &mut std::collections::BTreeSet<String>) {
    if let Some(chain) = member_chain(node) {
        if let [root, ns, name] = chain.as_slice() {
            if root == "camunda" && ns == "secrets" {
                out.insert(name.clone());
            }
        }
        return;
    }
    // A `Member` whose base is not itself a pure variable/member chain (e.g.
    // `({token: camunda.secrets.TOKEN}).token`) still has a base worth walking:
    // the member access does not extend a reference chain, it projects a value
    // that may CARRY one. Recurse into the base so the reference is found. A
    // pure chain was already handled (and excluded) above, so this only adds
    // the non-chain case.
    if let ast::Node::Member(base, _) = node {
        collect_secret_paths(base, out);
        return;
    }
    collect_vars_shallow(node, out);
}

/// The dotted path a pure `Var`/`Member` subtree spells (`a.b.c` →
/// `["a", "b", "c"]`); `None` when the subtree contains anything else.
fn member_chain(node: &ast::Node) -> Option<Vec<String>> {
    match node {
        ast::Node::Var(name) => Some(vec![name.clone()]),
        ast::Node::Member(base, name) => {
            let mut chain = member_chain(base)?;
            chain.push(name.clone());
            Some(chain)
        }
        _ => None,
    }
}

/// Recurses into every child of `node`, for the non-chain nodes of
/// [`collect_secret_paths`].
fn collect_vars_shallow(node: &ast::Node, out: &mut std::collections::BTreeSet<String>) {
    use ast::Node;
    let mut recur = |n: &ast::Node| collect_secret_paths(n, out);
    match node {
        Node::Null
        | Node::BoolLit(_)
        | Node::NumLit(..)
        | Node::StrLit(_)
        | Node::AtLit(_)
        | Node::Var(_)
        | Node::Member(..) => {}
        Node::Index(a, b) | Node::Bin(_, a, b) | Node::In(a, b) => {
            recur(a);
            recur(b);
        }
        Node::Neg(inner) | Node::Not(inner) | Node::InstanceOf(inner, _) => recur(inner),
        Node::List(items) => items.iter().for_each(&mut recur),
        Node::Context(entries) => entries.iter().for_each(|(_, n)| recur(n)),
        Node::If(a, b, c) | Node::Between(a, b, c) => {
            recur(a);
            recur(b);
            recur(c);
        }
        Node::For(clauses, body) | Node::Quant(_, clauses, body) => {
            clauses.iter().for_each(|(_, n)| recur(n));
            recur(body);
        }
        Node::FuncDef(_, body) => recur(body),
        Node::Call(callee, args) => {
            recur(callee);
            match args {
                ast::CallArgs::Positional(ns) => ns.iter().for_each(&mut recur),
                ast::CallArgs::Named(ns) => ns.iter().for_each(|(_, n)| recur(n)),
            }
        }
        Node::Range(r) => {
            if let Some(s) = &r.start {
                recur(s);
            }
            if let Some(e) = &r.end {
                recur(e);
            }
        }
    }
}

/// Walks a FEEL AST, collecting the name of every [`ast::Node::Var`] it contains.
/// A dotted path `a.b` parses to `Member(Var("a"), "b")`, so recursing into the
/// base of a member/index access naturally yields the root variable. Names bound
/// by `for`/`some`/`every`/`function(...)` are stored as plain strings (not
/// `Var` nodes), so they are not collected as external dependencies.
fn collect_vars(node: &ast::Node, out: &mut std::collections::BTreeSet<String>) {
    use ast::Node;
    match node {
        Node::Var(name) => {
            out.insert(name.clone());
        }
        Node::Null | Node::BoolLit(_) | Node::NumLit(..) | Node::StrLit(_) | Node::AtLit(_) => {}
        Node::Member(base, _) => collect_vars(base, out),
        Node::Index(base, idx) => {
            collect_vars(base, out);
            collect_vars(idx, out);
        }
        Node::Neg(inner) | Node::Not(inner) => collect_vars(inner, out),
        Node::Bin(_, l, r) => {
            collect_vars(l, out);
            collect_vars(r, out);
        }
        Node::List(items) => items.iter().for_each(|n| collect_vars(n, out)),
        Node::Context(entries) => entries.iter().for_each(|(_, n)| collect_vars(n, out)),
        Node::If(c, t, e) => {
            collect_vars(c, out);
            collect_vars(t, out);
            collect_vars(e, out);
        }
        Node::For(clauses, body) | Node::Quant(_, clauses, body) => {
            clauses.iter().for_each(|(_, n)| collect_vars(n, out));
            collect_vars(body, out);
        }
        Node::Between(a, b, c) => {
            collect_vars(a, out);
            collect_vars(b, out);
            collect_vars(c, out);
        }
        Node::In(a, b) => {
            collect_vars(a, out);
            collect_vars(b, out);
        }
        Node::InstanceOf(inner, _) => collect_vars(inner, out),
        Node::FuncDef(_, body) => collect_vars(body, out),
        Node::Call(callee, args) => {
            collect_vars(callee, out);
            match args {
                ast::CallArgs::Positional(ns) => ns.iter().for_each(|n| collect_vars(n, out)),
                ast::CallArgs::Named(ns) => ns.iter().for_each(|(_, n)| collect_vars(n, out)),
            }
        }
        Node::Range(r) => {
            if let Some(s) = &r.start {
                collect_vars(s, out);
            }
            if let Some(e) = &r.end {
                collect_vars(e, out);
            }
        }
    }
}

/// The set of variable names a FEEL expression references from its ENCLOSING
/// scope — [`referenced_variables`] minus the uses a local binding
/// (`for`/`some`/`every` clause, context entry, or `function(...)` parameter)
/// covers.
///
/// Used where the question is "does this expression READ a name the surrounding
/// scope must supply?" rather than "which names appear in it?": a multi-instance
/// body deciding whether an io-mapping touches a per-child binding must not skip
/// a self-contained mapping like `=for item in [1,2] return item` merely
/// because the `inputElement` is also named `item` — that `item` is the loop
/// variable, not the absent child binding. The binding walk mirrors the
/// evaluator's scoping exactly: a `for`/`some`/`every` clause name binds from
/// the NEXT clause onward (its own source list is evaluated outside it), a
/// context entry key binds from the next entry onward, a `function(...)`
/// parameter binds over the whole body, and a list filter (`base[predicate]`)
/// binds `item` over the predicate — plus, for a filter over literal context
/// elements, each element's entry keys (`=[{price: 1}][price > 0]` binds
/// `price`). A BARE variable index stays a genuine outer reference only when
/// the name is already in scope (`orders[item]` with an outer `item` resolves
/// numerically); out of scope it is a filter and binds `item`
/// (`=[true, false][item]`). Returns an empty set if the expression
/// cannot be parsed — the caller then sees no external reference (the
/// evaluation itself surfaces the parse error).
pub fn free_variables(expr: &str) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    if let Ok(tokens) = lex_for_analysis(expr) {
        if let Ok(node) = parser::parse(tokens) {
            let mut bound = std::collections::BTreeSet::new();
            collect_free_vars(&node, &mut bound, &mut out);
        }
    }
    out
}

/// Walks a FEEL AST collecting the [`ast::Node::Var`] uses not covered by an
/// enclosing local binding. `bound` is the set of names in scope at `node`; a
/// binder extends it for the subexpressions it scopes over (see
/// [`free_variables`]).
fn collect_free_vars(
    node: &ast::Node,
    bound: &mut std::collections::BTreeSet<String>,
    out: &mut std::collections::BTreeSet<String>,
) {
    use ast::Node;
    match node {
        Node::Var(name) => {
            if !bound.contains(name) {
                out.insert(name.clone());
            }
        }
        Node::Null | Node::BoolLit(_) | Node::NumLit(..) | Node::StrLit(_) | Node::AtLit(_) => {}
        Node::Member(base, _) => collect_free_vars(base, bound, out),
        Node::Index(base, idx) => {
            collect_free_vars(base, bound, out);
            // `base[idx]` is a numeric index when `idx` evaluates to a number
            // in the CURRENT scope, otherwise a boolean filter evaluated per
            // element (eval_index). eval_node NEVER errors on a Var (an
            // unknown name yields Null, or the builtin function value), so
            // the numeric probe fails exactly when `idx` does not evaluate
            // to a number in the current scope — and the filter frame then
            // binds `item` to the element under test plus, for a context
            // element, every entry key of that element. A static walk cannot
            // know a variable base's elements, so it cannot foresee which
            // entry names a filter would bind: it settles what it can and
            // treats the rest as a filter, mirroring the dependency question
            // this walk answers — with `inputElement="item"` absent at the
            // body level, skipping the mapping is exactly the tolerated case
            // for a genuine outer reference, while a self-contained filter
            // must not skip.
            match idx.as_ref() {
                // A literal number is always a numeric index: no filter, no
                // binding.
                Node::NumLit(..) => {}
                // A BARE variable index resolves numerically whenever the
                // current scope supplies the name, so an IN-SCOPE use
                // (`orders[item]` with an outer `item`) is a genuine outer
                // reference and stays free. An OUT-OF-SCOPE bare variable is
                // never numeric (eval_node yields Null for it), so the
                // subscript is a filter and binds `item` over it —
                // `=[true, false][item]` is self-contained.
                Node::Var(name) => {
                    if !bound.contains(name) {
                        let mut inner = bound.clone();
                        inner.insert("item".to_string());
                        collect_free_vars(idx, &mut inner, out);
                    }
                }
                // Any other index shape is treated as a filter: bind `item`
                // over the predicate, plus the entry keys of literal context
                // elements in the base (`=[{price: 1}][price > 0]` binds
                // `price`). A variable base's elements are unknowable
                // statically, so its entry names cannot be settled here.
                _ => {
                    let mut inner = bound.clone();
                    inner.insert("item".to_string());
                    if let Node::List(items) = base.as_ref() {
                        for item in items {
                            if let Node::Context(entries) = item {
                                inner.extend(entries.iter().map(|(key, _)| key.clone()));
                            }
                        }
                    }
                    collect_free_vars(idx, &mut inner, out);
                }
            }
        }
        Node::Neg(inner) | Node::Not(inner) => collect_free_vars(inner, bound, out),
        Node::Bin(_, l, r) => {
            collect_free_vars(l, bound, out);
            collect_free_vars(r, bound, out);
        }
        Node::List(items) => items.iter().for_each(|n| collect_free_vars(n, bound, out)),
        Node::Context(entries) => {
            // An entry's value is evaluated with the preceding entries in
            // scope, and its key binds from the NEXT entry onward.
            let mut inner = bound.clone();
            for (key, value) in entries {
                collect_free_vars(value, &mut inner, out);
                inner.insert(key.clone());
            }
        }
        Node::If(c, t, e) => {
            collect_free_vars(c, bound, out);
            collect_free_vars(t, bound, out);
            collect_free_vars(e, bound, out);
        }
        Node::For(clauses, body) | Node::Quant(_, clauses, body) => {
            // A clause's source list is evaluated with the PRECEDING clause
            // variables in scope; its own variable binds from the next clause
            // onward and over the body.
            let mut inner = bound.clone();
            for (name, source) in clauses {
                collect_free_vars(source, &mut inner, out);
                inner.insert(name.clone());
            }
            collect_free_vars(body, &mut inner, out);
        }
        Node::Between(a, b, c) => {
            collect_free_vars(a, bound, out);
            collect_free_vars(b, bound, out);
            collect_free_vars(c, bound, out);
        }
        Node::In(a, b) => {
            collect_free_vars(a, bound, out);
            collect_free_vars(b, bound, out);
        }
        Node::InstanceOf(inner, _) => collect_free_vars(inner, bound, out),
        Node::FuncDef(params, body) => {
            let mut inner = bound.clone();
            inner.extend(params.iter().cloned());
            collect_free_vars(body, &mut inner, out);
        }
        Node::Call(callee, args) => {
            collect_free_vars(callee, bound, out);
            match args {
                ast::CallArgs::Positional(ns) => {
                    ns.iter().for_each(|n| collect_free_vars(n, bound, out))
                }
                ast::CallArgs::Named(ns) => ns
                    .iter()
                    .for_each(|(_, n)| collect_free_vars(n, bound, out)),
            }
        }
        Node::Range(r) => {
            if let Some(s) = &r.start {
                collect_free_vars(s, bound, out);
            }
            if let Some(e) = &r.end {
                collect_free_vars(e, bound, out);
            }
        }
    }
}

/// Whether `expr` nests deeper than the FEEL parser's maximum depth (#2301).
/// Deploy rejects such an expression up front; any other parse failure is left
/// to the runtime incident path.
pub fn exceeds_max_nesting_depth(expr: &str) -> bool {
    lex(expr).is_ok_and(parser::exceeds_max_depth)
}

/// The maximum FEEL expression nesting depth (#2301).
pub const MAX_NESTING_DEPTH: usize = parser::MAX_NESTING_DEPTH;

fn evaluate(expr: &str, ctx: &BTreeMap<String, Value>) -> Result<value::FeelVal, FeelError> {
    let tokens = lex(expr)?;
    let node = parser::parse(tokens)?;
    eval::evaluate(&node, ctx)
}

/// The result of [`eval_with_provenance`]: the evaluated [`Value`] plus the
/// trusted `camunda.secrets.<name>` secret names the evaluation surfaced.
pub struct EvaluatedWithProvenance {
    /// The expression's result.
    pub value: Value,
    /// The trusted secret names whose references reach the result, sorted for
    /// a deterministic wire projection.
    pub referenced_secrets: Vec<String>,
}

/// Evaluates a FEEL expression, additionally reporting the trusted
/// `camunda.secrets.<name>` references the result carries (#1296, Camunda 8.10
/// `referencedSecrets`).
///
/// `trusted_roots` are the base-context variable names the host trusts to carry
/// secret references (the `SECRET_REFERENCE`-kind cluster variables).
///
/// Attribution is **structural and fail-closed** (PR #1636 round-8 review,
/// human-approved): a secret is reported ONLY when the expression's result is
/// structurally a trusted reference, per the expression's own shape —
///
/// 1. a bare `camunda.secrets.<name>` literal path as the whole result;
/// 2. a direct read (a name, member path, or numeric index chain) of a
///    TRUSTED variable whose selected value carries the reference;
/// 3. a list or context literal whose elements/entries are each (1) or (2),
///    composed recursively.
///
/// Anything else — a conditional, a function call, an operator, a filter, a
/// concatenation — reports **nothing**, even when its result happens to be a
/// trusted variable's reference text. This is a deliberate security choice of
/// false negatives over false positives: an unreported reference stays
/// unresolved (visible and safe), while an untrusted request-body value
/// reported as trusted would let caller-side resolution be steered by
/// attacker-controlled input (an exfiltration vector). Post-hoc attribution
/// (the differential re-evaluation this replaced) leaked trust across control
/// flow twice — a condition on a trusted variable flips branches between runs
/// (`if t = "camunda.secrets.TOKEN" then u else t`), and a computed or
/// discarded string is indistinguishable from a trusted one by value alone —
/// so provenance is never inferred across control flow. Full value-level
/// origin tagging is tracked as a follow-up.
pub fn eval_with_provenance(
    expr: &str,
    ctx: &BTreeMap<String, Value>,
    trusted_roots: impl IntoIterator<Item = String>,
) -> Result<EvaluatedWithProvenance, FeelError> {
    let tokens = lex(expr)?;
    let node = parser::parse(tokens)?;
    let value = eval::evaluate(&node, ctx)?.into_stored_value()?;

    let trusted: BTreeSet<String> = trusted_roots.into_iter().collect();
    // Trusted attribution is an occurrence MULTISET, reconciled against the
    // occurrences the result actually carries: a name is reported only when
    // every occurrence of it in the result is structurally attributed. Any
    // extra occurrence (a computed child, an untrusted variable holding the
    // same text) or any attributed occurrence that did not survive (an
    // overwritten key) fails the name closed — `referencedSecrets` is keyed by
    // name, so one untrusted occurrence must taint the name (round-9 review).
    let mut attributed = BTreeMap::new();
    structural_secret_names(&node, ctx, &trusted, &BTreeSet::new(), &mut attributed);
    let mut actual = BTreeMap::new();
    count_secret_names_value(&value, &mut actual);
    let mut referenced_secrets: Vec<String> = attributed
        .into_iter()
        .filter(|(name, n)| actual.get(name) == Some(n))
        .map(|(name, _)| name)
        .collect();
    referenced_secrets.sort();
    Ok(EvaluatedWithProvenance {
        value,
        referenced_secrets,
    })
}

/// One step of a direct-read chain: a member (map key) or a FEEL (1-based)
/// list index. Kept distinct so `cfg[2]` never reads the map key `"2"`.
enum ReadStep {
    Key(String),
    Index(usize),
}

/// A direct-read chain rooted at a variable: `x`, `x.a`, `x[1]`, `x.a[2].b`.
/// `None` for any other shape (a filter, a computed base, a non-positive or
/// fractional subscript).
fn read_chain(node: &ast::Node) -> Option<(String, Vec<ReadStep>)> {
    match node {
        ast::Node::Var(name) => Some((name.clone(), Vec::new())),
        ast::Node::Member(base, key) => {
            let (root, mut steps) = read_chain(base)?;
            steps.push(ReadStep::Key(key.clone()));
            Some((root, steps))
        }
        ast::Node::Index(base, index) => match index.as_ref() {
            ast::Node::NumLit(n, true) if *n >= 1.0 && n.fract() == 0.0 => {
                let (root, mut steps) = read_chain(base)?;
                steps.push(ReadStep::Index(*n as usize));
                Some((root, steps))
            }
            _ => None,
        },
        _ => None,
    }
}

/// The trusted secret-name occurrences of an expression whose result is
/// *structurally* a trusted reference — the fail-closed shapes
/// [`eval_with_provenance`] documents. Anything else contributes nothing.
/// `shadowed` holds the names bound by enclosing context literals (FEEL
/// context entries see the preceding keys), which are never the base
/// context's variables.
fn structural_secret_names(
    node: &ast::Node,
    ctx: &BTreeMap<String, Value>,
    trusted: &BTreeSet<String>,
    shadowed: &BTreeSet<String>,
    out: &mut BTreeMap<String, usize>,
) {
    match node {
        ast::Node::Var(_) | ast::Node::Member(..) | ast::Node::Index(..) => {
            let Some((root, steps)) = read_chain(node) else {
                return;
            };
            // (1) A bare `camunda.secrets.<name>` literal path — only while
            // `camunda` is UNBOUND (neither a base-context variable nor a
            // local key), else it is an ordinary read of that binding.
            if root == "camunda" && !ctx.contains_key("camunda") && !shadowed.contains("camunda") {
                if let [ReadStep::Key(s), ReadStep::Key(name)] = steps.as_slice() {
                    if s == "secrets" {
                        let n = out.entry(name.clone()).or_default();
                        *n = n.saturating_add(1);
                    }
                }
                return;
            }
            // (2) A direct read of a TRUSTED base-context variable.
            if trusted.contains(&root) && !shadowed.contains(&root) {
                if let Some(v) = direct_read_value(&root, &steps, ctx) {
                    count_secret_names_value(v, out);
                }
            }
        }
        // (3) List / context literals compose their children's shapes.
        ast::Node::List(items) => items
            .iter()
            .for_each(|n| structural_secret_names(n, ctx, trusted, shadowed, out)),
        ast::Node::Context(entries) => {
            // Duplicate keys overwrite: fail the whole literal closed.
            let mut keys = BTreeSet::new();
            if !entries.iter().all(|(k, _)| keys.insert(k.as_str())) {
                return;
            }
            let mut scope = shadowed.clone();
            for (k, n) in entries {
                structural_secret_names(n, ctx, trusted, &scope, out);
                scope.insert(k.clone());
            }
        }
        _ => {}
    }
}

/// The value a direct-read chain selects from the base context; `None` when
/// any step is absent or mismatches the value's shape (a key into a list, an
/// index into a map).
fn direct_read_value<'v>(
    root: &str,
    steps: &[ReadStep],
    ctx: &'v BTreeMap<String, Value>,
) -> Option<&'v Value> {
    let mut v = ctx.get(root)?;
    for step in steps {
        v = match (v, step) {
            (Value::Map(entries), ReadStep::Key(k)) => entries.get(k)?,
            (Value::List(items), ReadStep::Index(i)) => items.get(i.checked_sub(1)?)?,
            _ => return None,
        };
    }
    Some(v)
}

/// Counts every whole-string `camunda.secrets.<name>` reference occurrence in
/// `v` (recursing into lists and maps).
fn count_secret_names_value(v: &Value, out: &mut BTreeMap<String, usize>) {
    match v {
        Value::Str(s) => {
            if let Some(name) = secret_reference_name(s) {
                let n = out.entry(name.to_string()).or_default();
                *n = n.saturating_add(1);
            }
        }
        Value::List(items) => items.iter().for_each(|i| count_secret_names_value(i, out)),
        Value::Map(entries) => entries
            .values()
            .for_each(|i| count_secret_names_value(i, out)),
        _ => {}
    }
}

/// Bounds the RAW source (before the marker/whitespace strip, so padding is
/// charged too — #2390), then strips the marker and lexes. The single entry
/// from an expression string to tokens.
fn lex(expr: &str) -> Result<Vec<lexer::Tok>, FeelError> {
    eval::charge_source(expr)?;
    lexer::tokenize(strip_marker(expr))
}

/// [`lex`] for static analysis (variable / secret derivation): bounded per
/// expression like [`lex`], but NOT charged to the shared source pool. The
/// evaluation that follows charges the source once, so charging here too
/// would count every analysed expression twice (#2608).
fn lex_for_analysis(expr: &str) -> Result<Vec<lexer::Tok>, FeelError> {
    eval::check_source_len(expr)?;
    lexer::tokenize(strip_marker(expr))
}

fn strip_marker(expr: &str) -> &str {
    let trimmed = expr.trim();
    // A single leading `=` marks a FEEL expression; `==` is the equality
    // operator and must be preserved.
    if trimmed.starts_with("==") {
        trimmed
    } else {
        trimmed.strip_prefix('=').unwrap_or(trimmed)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn variable_reference_root_accepts_only_bare_variables_and_paths() {
        // #1518: these are the MI outputElement shapes Zeebe seeds locally.
        assert_eq!(
            variable_reference_root("=result").as_deref(),
            Some("result")
        );
        assert_eq!(variable_reference_root("result").as_deref(), Some("result"));
        assert_eq!(variable_reference_root("=a.b.c").as_deref(), Some("a"));
        // Anything computed is not a variable to seed.
        for expr in [
            "=a[1]", "=a + 1", "=f(a)", "={x: a}", "=\"a\"", "=1", "=", "=a +",
        ] {
            assert_eq!(variable_reference_root(expr), None, "{expr}");
        }
    }

    fn ctx(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    // --- ported baseline coverage ------------------------------------------

    #[test]
    fn referenced_variables_derives_dependencies() {
        let vars = |e: &str| {
            let mut v: Vec<String> = referenced_variables(e).into_iter().collect();
            v.sort();
            v
        };
        assert_eq!(vars("=x > 1"), vec!["x"]);
        assert_eq!(vars("=x > 1 and y < 5"), vec!["x", "y"]);
        // A member/index access depends on the root variable only.
        assert_eq!(vars("=x.y.z = true"), vec!["x"]);
        assert_eq!(vars("=orders[1] > amount"), vec!["amount", "orders"]);
        // Literals reference nothing.
        assert!(vars("=1 > 0").is_empty());
    }

    /// #1296: the literal `camunda.secrets.<name>` paths of an expression (the
    /// trusted direct-reference half of Camunda 8.10 `referencedSecrets`).
    #[test]
    fn literal_secret_references_finds_direct_paths() {
        let refs = |e: &str| {
            let mut v: Vec<String> = literal_secret_references(e).into_iter().collect();
            v.sort();
            v
        };
        assert_eq!(refs("=camunda.secrets.token"), vec!["token"]);
        assert_eq!(refs("camunda.secrets.token"), vec!["token"]);
        // Inside a larger expression.
        assert_eq!(
            refs(r#"=camunda.secrets.a + camunda.secrets.b"#),
            vec!["a", "b"]
        );
        // A reference-shaped STRING literal is not a path.
        assert!(refs(r#"="camunda.secrets.token""#).is_empty());
        // An incomplete chain is not a reference.
        assert!(refs("=camunda.secrets").is_empty());
        assert!(refs("=camunda.other.token").is_empty());
        // A chain extended past the name is not a reference.
        assert!(refs("=camunda.secrets.a.b").is_empty());
        // An unparseable expression has no known reference.
        assert!(refs("=for in").is_empty());
        // No false positives on ordinary variables.
        assert!(refs("=secrets.token").is_empty());
        assert!(refs("=x + 1").is_empty());
        // #1296 finding: a member access whose base is NOT a pure chain still
        // walks the base, so a reference carried by a context literal is found.
        assert_eq!(
            refs(r#"=({token: camunda.secrets.TOKEN}).token"#),
            vec!["TOKEN"]
        );
        assert_eq!(
            refs(r#"=({a: camunda.secrets.A, b: camunda.secrets.B}).a"#),
            vec!["A", "B"]
        );
    }

    #[test]
    fn secret_reference_name_parses_the_reference_shape() {
        assert_eq!(
            secret_reference_name("camunda.secrets.TOKEN"),
            Some("TOKEN")
        );
        assert_eq!(secret_reference_name("camunda.secrets."), None);
        assert_eq!(secret_reference_name("camunda.secrets"), None);
        assert_eq!(secret_reference_name("TOKEN"), None);
        assert_eq!(secret_reference_name("x camunda.secrets.TOKEN"), None);
    }

    #[test]
    fn free_variables_excludes_locally_bound_uses() {
        let free = |e: &str| {
            let mut v: Vec<String> = free_variables(e).into_iter().collect();
            v.sort();
            v
        };
        // A plain reference is free.
        assert_eq!(free("=x > 1"), vec!["x"]);
        // A `for`/`some` clause variable binds over its body and the following
        // clauses, but not over its own source list.
        assert!(free("=for item in [1, 2] return item").is_empty());
        assert_eq!(
            free("=for item in orders return item.price"),
            vec!["orders"]
        );
        assert_eq!(
            free("=for a in xs, b in a return b"),
            vec!["xs"],
            "a clause source sees the preceding clause variables, not its own"
        );
        assert!(free("=some item in [1] satisfies item > 0").is_empty());
        // A use OUTSIDE the binding is still free.
        assert_eq!(
            free("=(for item in [1] return item)[1] + item"),
            vec!["item"]
        );
        // A context entry key binds from the next entry onward.
        assert!(free("={item: 1, y: item}.y").is_empty());
        assert_eq!(free("={item: seed}.item"), vec!["seed"]);
        // A function parameter binds over the body.
        assert!(free("=function(item) item + 1").is_empty());
        assert_eq!(free("=function(item) item + k"), vec!["k"]);
        // A list FILTER (`base[predicate]`) binds `item` to the element under
        // test over the predicate (eval_index): a predicate whose only use of
        // the name is that filter-local binding is self-contained.
        assert!(free("=[1, 2][item > 0]").is_empty());
        assert_eq!(free("=orders[item.price > limit]"), vec!["limit", "orders"]);
        // A bare variable index that is NOT in scope is not numeric, so the
        // subscript is a filter at runtime and binds `item` over it
        // (eval_index): `=[true, false][item]` is self-contained.
        assert!(free("=[true, false][item]").is_empty());
        // The same holds for a list base: with `item` absent the subscript is
        // a filter, so `orders[item]` reads only the base (probe-verified:
        // an unbound `item` yields `List([])`, never a numeric index).
        assert_eq!(free("=orders[item]"), vec!["orders"]);
        // A filter over context elements also binds each element's entries,
        // so `=[{price: 1}][price > 0]` reads nothing from the outer scope.
        assert!(free("=[{price: 1}][price > 0]").is_empty());
        // A filter over a VARIABLE base cannot settle the elements' entry
        // names statically (their values are unknowable), so a name colliding
        // with an entry stays free: with `orders = [{price: …}]` the runtime
        // binds `price`, but the walk must keep it free — the base alone is
        // not proof the binding exists.
        assert_eq!(free("=orders[price > 0]"), vec!["orders", "price"]);
        // An unparsable expression has no known free reference.
        assert!(free("=for in").is_empty());
    }

    #[test]
    fn evaluates_literals_and_arithmetic() {
        let c = ctx(&[]);
        assert_eq!(eval("1 + 2 * 3", &c), Ok(Value::Int(7)));
        assert_eq!(eval("(1 + 2) * 3", &c), Ok(Value::Int(9)));
        assert_eq!(eval("7 / 2", &c), Ok(Value::Double(3.5)));
        assert_eq!(eval("10 / 0", &c), Ok(Value::Null));
        assert_eq!(eval("-5 + 8", &c), Ok(Value::Int(3)));
        assert_eq!(eval("2 ** 10", &c), Ok(Value::Int(1024)));
    }

    #[test]
    fn resolves_variables_and_strips_marker() {
        let c = ctx(&[("amount", Value::Int(42))]);
        assert_eq!(eval("=amount", &c), Ok(Value::Int(42)));
        assert_eq!(eval("amount + 8", &c), Ok(Value::Int(50)));
        assert_eq!(eval("missing", &c), Ok(Value::Null));
    }

    /// #1296 review (round 8, human-approved fail-closed redesign): a secret
    /// is reported ONLY when the expression's result is *structurally* a
    /// trusted reference — post-hoc attribution never infers provenance across
    /// control flow, operators, or calls. The allowed shapes, pinned red-first:
    ///
    /// 1. a bare `camunda.secrets.<name>` literal path as the whole result;
    /// 2. a direct read (name or member path) of a TRUSTED variable whose
    ///    selected value carries the reference;
    /// 3. a list or context literal whose elements/entries are each (1) or
    ///    (2), composed recursively.
    ///
    /// Anything else — a conditional, a call, an operator, a filter, a
    /// concatenation — reports nothing (false negatives over false positives:
    /// an unreported reference is visible and safe; an untrusted value
    /// reported as trusted is an exfiltration vector).
    /// PR #1636 round-9 findings: overridden `camunda` root, index vs key,
    /// equal-text untrusted occurrence, context shadowing / duplicate keys.
    #[test]
    fn eval_with_provenance_round9_fail_closed() {
        let r = |s: &str| Value::Str(s.into());
        let tok = "camunda.secrets.TOKEN";
        let prov = |e: &str, c: &BTreeMap<String, Value>, trusted: &[&str]| {
            eval_with_provenance(
                e,
                c,
                trusted.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
            )
            .unwrap()
        };
        // Untrusted base binding of `camunda` is not the literal path.
        let body_camunda = Value::Map(
            [(
                "secrets".to_string(),
                Value::Map([("TOKEN".to_string(), r(tok))].into_iter().collect()),
            )]
            .into_iter()
            .collect(),
        );
        let c = ctx(&[("camunda", body_camunda)]);
        assert!(prov("camunda.secrets.TOKEN", &c, &[])
            .referenced_secrets
            .is_empty());
        // Index into a map is not the string key "2".
        let c = ctx(&[
            (
                "cfg",
                Value::Map([("2".to_string(), r(tok))].into_iter().collect()),
            ),
            ("u", r(tok)),
        ]);
        let out = prov("[cfg[2], u]", &c, &["cfg"]);
        assert!(out.referenced_secrets.is_empty());
        // Equal text from an untrusted variable taints the name.
        let c = ctx(&[("t", r(tok)), ("u", r(tok))]);
        assert!(prov("[t, u]", &c, &["t"]).referenced_secrets.is_empty());
        assert!(prov("{a: t, b: u}", &c, &["t"])
            .referenced_secrets
            .is_empty());
        assert!(prov("[t, u + \"\"]", &c, &["t"])
            .referenced_secrets
            .is_empty());
        // Sequential context binding shadows the trusted root.
        assert!(prov("{t: u, result: t}", &c, &["t"])
            .referenced_secrets
            .is_empty());
        // Duplicate key overwritten by an untrusted value.
        assert!(prov("{a: camunda.secrets.TOKEN, a: u}", &c, &["t"])
            .referenced_secrets
            .is_empty());
        // Sanity: all-trusted composition still reports.
        assert_eq!(
            prov("[t, camunda.secrets.TOKEN]", &c, &["t"]).referenced_secrets,
            vec!["TOKEN"]
        );
    }

    #[test]
    fn eval_with_provenance_fail_closed_structural_shapes() {
        let prov = |e: &str, c: &BTreeMap<String, Value>, trusted: &[&str]| {
            eval_with_provenance(
                e,
                c,
                trusted.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
            )
            .unwrap()
            .referenced_secrets
        };
        let t = ctx(&[("t", Value::Str("camunda.secrets.TOKEN".into()))]);

        // --- (1) A bare literal path as the whole result ----------------
        assert_eq!(
            prov("camunda.secrets.DIRECT", &ctx(&[]), &[]),
            vec!["DIRECT"]
        );

        // --- (2) A direct trusted-variable read --------------------------
        assert_eq!(prov("t", &t, &["t"]), vec!["TOKEN"]);
        // A member path into a structured trusted value.
        let c = ctx(&[(
            "cfg",
            Value::Map(
                [(
                    "token".to_string(),
                    Value::Str("camunda.secrets.NESTED".into()),
                )]
                .into_iter()
                .collect(),
            ),
        )]);
        assert_eq!(prov("cfg.token", &c, &["cfg"]), vec!["NESTED"]);
        // A numeric index into a trusted list is a direct read of the element.
        let c = ctx(&[(
            "arr",
            Value::List(vec![Value::Str("camunda.secrets.FIRST".into())]),
        )]);
        assert_eq!(prov("arr[1]", &c, &["arr"]), vec!["FIRST"]);
        // An UNtrusted variable's reference text is never reported.
        assert!(prov("t", &t, &[]).is_empty());
        // A trusted variable whose value carries no reference reports nothing.
        let c = ctx(&[("flag", Value::Bool(true))]);
        assert!(prov("flag", &c, &["flag"]).is_empty());

        // --- (3) List/context literals composed of allowed shapes --------
        assert_eq!(
            prov("[camunda.secrets.A, camunda.secrets.B]", &ctx(&[]), &[]),
            vec!["A", "B"]
        );
        // Repeated literals keep their names.
        assert_eq!(
            prov(
                "[camunda.secrets.TOKEN, camunda.secrets.TOKEN]",
                &ctx(&[]),
                &[]
            ),
            vec!["TOKEN"]
        );
        // Trusted reads compose with literals in one literal.
        assert_eq!(
            prov("[t, camunda.secrets.OTHER]", &t, &["t"]),
            vec!["OTHER", "TOKEN"]
        );
        // A context literal's entries compose the same way.
        assert_eq!(
            prov(r#"{a: t, b: camunda.secrets.B}"#, &t, &["t"]),
            vec!["B", "TOKEN"]
        );
        // Nesting composes recursively.
        assert_eq!(
            prov("[[camunda.secrets.NESTED]]", &ctx(&[]), &[]),
            vec!["NESTED"]
        );
        // An untrusted element in a literal is skipped, not trusted.
        let c = ctx(&[
            ("t", Value::Str("camunda.secrets.TOKEN".into())),
            ("u", Value::Str("camunda.secrets.U_COPY".into())),
        ]);
        assert_eq!(
            prov("[t, u]", &c, &["t"]),
            vec!["TOKEN"],
            "the untrusted element reports nothing; the trusted one still surfaces"
        );
        // A trusted root named `camunda` does not confuse the literal-path
        // shape with a variable read (the sentinel normally shadows it, but a
        // base binding wins if one exists): the literal is still reported as
        // a literal, and the variable's own reference-valued entry is not
        // double-counted through the trusted-read path.
        let c = ctx(&[(
            "camunda",
            Value::Map(
                [(
                    "secrets".to_string(),
                    Value::Map(
                        [(
                            "TOKEN".to_string(),
                            Value::Str("camunda.secrets.TOKEN".into()),
                        )]
                        .into_iter()
                        .collect(),
                    ),
                )]
                .into_iter()
                .collect(),
            ),
        )]);
        assert_eq!(
            prov("camunda.secrets.TOKEN", &c, &["camunda"]),
            vec!["TOKEN"]
        );

        // --- Everything else reports nothing -----------------------------
        let c = ctx(&[
            ("t", Value::Str("camunda.secrets.TOKEN".into())),
            ("u", Value::Str("camunda.secrets.TOKEN".into())),
        ]);
        // The branch-flip leak (round-7 review): the trusted condition must
        // not launder the untrusted branch value.
        assert!(
            prov(
                r#"if t = "camunda.secrets.TOKEN" then u else t"#,
                &c,
                &["t"]
            )
            .is_empty(),
            "a conditional reports nothing, even when it returns a trusted variable"
        );
        // An untrusted value with the same text as a trusted reference.
        assert!(prov("u", &c, &["t"]).is_empty());
        assert!(prov("fromAi(camunda.secrets.TOKEN, u)", &c, &["t"]).is_empty());
        // Operators, concatenation, filters, calls, conditionals: nothing.
        assert!(prov(r#"t + "!""#, &c, &["t"]).is_empty());
        assert!(prov(r#"t = "camunda.secrets.TOKEN""#, &c, &["t"]).is_empty());
        assert!(
            prov("[t][1]", &c, &["t"]).is_empty(),
            "an index into a literal is not a literal"
        );
        assert!(prov("(function(x) x)(t)", &c, &["t"]).is_empty());
        assert!(prov("if true then t else null", &c, &["t"]).is_empty());
    }

    #[test]
    fn evaluates_comparisons_and_equality() {
        let c = ctx(&[
            ("amount", Value::Int(42)),
            ("name", Value::Str("ann".into())),
        ]);
        assert_eq!(eval("amount > 10", &c), Ok(Value::Bool(true)));
        assert_eq!(eval("amount >= 42", &c), Ok(Value::Bool(true)));
        assert_eq!(eval("amount = 42", &c), Ok(Value::Bool(true)));
        assert_eq!(eval("amount != 7", &c), Ok(Value::Bool(true)));
        assert_eq!(eval("amount = 42.0", &c), Ok(Value::Bool(true)));
        assert_eq!(eval(r#"name = "ann""#, &c), Ok(Value::Bool(true)));
        assert_eq!(eval(r#"name < "bob""#, &c), Ok(Value::Bool(true)));
    }

    #[test]
    fn evaluates_boolean_logic() {
        let c = ctx(&[("a", Value::Bool(true)), ("b", Value::Bool(false))]);
        assert_eq!(eval("a and b", &c), Ok(Value::Bool(false)));
        assert_eq!(eval("a or b", &c), Ok(Value::Bool(true)));
        assert_eq!(eval("not(b)", &c), Ok(Value::Bool(true)));
        assert_eq!(eval("not b", &c), Ok(Value::Bool(true)));
    }

    #[test]
    fn member_access_reads_context_entries() {
        let mut order = BTreeMap::new();
        order.insert("total".to_string(), Value::Int(99));
        let c = ctx(&[("order", Value::Map(order))]);
        assert_eq!(eval("order.total", &c), Ok(Value::Int(99)));
        assert_eq!(eval("order.total > 50", &c), Ok(Value::Bool(true)));
        assert_eq!(eval("order.missing", &c), Ok(Value::Null));
    }

    #[test]
    fn eval_bool_and_string_helpers() {
        let c = ctx(&[
            ("jobType", Value::Str("payment".into())),
            ("n", Value::Int(3)),
        ]);
        assert_eq!(eval_string("=jobType", &c), Ok("payment".to_string()));
        assert_eq!(eval_string("=n", &c), Ok("3".to_string()));
        assert_eq!(eval_bool("n > 1", &c), Ok(true));
        assert!(eval_bool("n", &c).is_err());
    }

    #[test]
    fn syntax_errors_are_reported() {
        let c = ctx(&[]);
        assert!(eval("1 +", &c).is_err());
        assert!(eval("(1 + 2", &c).is_err());
    }

    /// Defect-class guard for #1392 / #1393 / #1394: an operator applied to
    /// ill-typed operands is a *suppressed failure* in feel-scala 1.22.1 (the
    /// version the pinned Zeebe embeds) — the result is `null`, never an
    /// evaluation error — and a non-boolean `if` condition takes the `else`
    /// branch. Every expected outcome below was captured from feel-scala 1.22.1
    /// (`formal/feel-scala/FeelScalaEval.java`), so the table *is* the Zeebe
    /// oracle for every operator family, not only the fuzzed subset.
    #[test]
    fn ill_typed_operators_yield_null_like_feel_scala() {
        let c = ctx(&[("name", Value::Str("ann".into()))]);
        let null = Ok(Value::Null);
        let t = Ok(Value::Bool(true));
        let f = Ok(Value::Bool(false));
        let two = Ok(Value::Int(2));
        let cases: &[(&str, &Result<Value, FeelError>)] = &[
            // #1392 — arithmetic, unary and comparison type errors → null.
            ("name + 1", &null),
            ("1 + true", &null),
            ("-false", &null),
            (r#"-"a""#, &null),
            ("- null", &null),
            ("not(5)", &null),
            ("not(5) = 6", &f),
            (r#""a" * 2"#, &null),
            (r#"2 ** "a""#, &null),
            ("2 ** null", &null),
            (r#""a" - "b""#, &null),
            (r#"1 / "a""#, &null),
            ("null + 1", &null),
            (r#"@"P1D" + 1"#, &null),
            (r#"date("2020-01-01") + 1"#, &null),
            (r#"1 < "a""#, &null),
            ("1 < null", &null),
            ("null < null", &null),
            (r#"date("2020-01-01") < 1"#, &null),
            (r#"1 between "a" and 3"#, &null),
            ("1 between null and 3", &null),
            ("null between 1 and 2", &null),
            (r#""a" in (2..5)"#, &null),
            (r#"1 in "a""#, &null),
            ("(1 + true) = null", &t),
            ("true and 5", &null),
            ("false and 5", &f),
            ("5 or true", &t),
            // #1393 — a non-boolean `if` condition takes the else branch.
            ("if 5 then 1 else 2", &two),
            ("if null then 1 else 2", &two),
            (r#"if "x" then 1 else 2"#, &two),
            ("if 1 + true then 1 else 2", &two),
            // #1394 — `=` / `!=` across mismatched non-null types → null.
            (r#"1 = "1""#, &null),
            (r#"false = "ab""#, &null),
            (r#"1 != "a""#, &null),
            ("1 = true", &null),
            ("true != 1", &null),
            ("[1] = 1", &null),
            ("{a:1} = 1", &null),
            (r#"date("2020-01-01") = 1"#, &null),
            // ...while null against a value, and nested mismatches, stay boolean.
            ("null = 1", &f),
            ("null != 1", &t),
            ("null = null", &t),
            (r#"[1,2] = [1,"a"]"#, &f),
            (r#"{a:1} = {a:"x"}"#, &f),
            ("[1] = [1]", &t),
            // List membership tolerates mismatched items.
            (r#"1 in [1,"a"]"#, &t),
            (r#""a" in [1,2]"#, &f),
            ("5 in null", &f),
            ("null in [1]", &f),
            ("1 in 1", &t),
        ];
        let mut failures = Vec::new();
        for (expr, want) in cases {
            let got = eval(expr, &c);
            if &got != *want {
                failures.push(format!("{expr}: got {got:?}, feel-scala {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn list_literals_and_equality() {
        let c = ctx(&[]);
        assert_eq!(
            eval("[1, 2, 3]", &c),
            Ok(Value::List(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3)
            ]))
        );
    }

    // --- new grammar -------------------------------------------------------

    #[test]
    fn quantifiers() {
        let docs = Value::List(vec![
            ctx_value(&[("status", Value::Str("OK".into()))]),
            ctx_value(&[("status", Value::Str("REJECTED".into()))]),
        ]);
        let c = ctx(&[("documents", docs)]);
        assert_eq!(
            eval_bool(r#"some d in documents satisfies d.status = "REJECTED""#, &c),
            Ok(true)
        );
        assert_eq!(
            eval_bool(r#"every d in documents satisfies d.status = "OK""#, &c),
            Ok(false)
        );
    }

    #[test]
    fn in_operator_with_list_and_range() {
        let c = ctx(&[
            ("t", Value::Str("CDD_REMINDER_7DAY".into())),
            ("n", Value::Int(5)),
        ]);
        assert_eq!(
            eval_bool(r#"t in ["CDD_REFRESH_REQUEST", "CDD_REMINDER_7DAY"]"#, &c),
            Ok(true)
        );
        assert_eq!(eval_bool("n in [1..10]", &c), Ok(true));
        assert_eq!(eval_bool("n in (5..10]", &c), Ok(false));
        assert_eq!(eval_bool("n in < 10", &c), Ok(true));
    }

    #[test]
    fn if_then_else_and_between() {
        let c = ctx(&[("score", Value::Int(680))]);
        assert_eq!(
            eval_string(r#"if score < 700 then "deny" else "approve""#, &c),
            Ok("deny".to_string())
        );
        assert_eq!(eval_bool("score between 600 and 700", &c), Ok(true));
    }

    #[test]
    fn for_comprehension_and_filter() {
        let c = ctx(&[]);
        assert_eq!(
            eval("for x in [1, 2, 3] return x * x", &c),
            Ok(Value::List(vec![
                Value::Int(1),
                Value::Int(4),
                Value::Int(9)
            ]))
        );
        assert_eq!(
            eval("[1, 2, 3, 4][item > 2]", &c),
            Ok(Value::List(vec![Value::Int(3), Value::Int(4)]))
        );
        assert_eq!(eval("[10, 20, 30][1]", &c), Ok(Value::Int(10)));
        assert_eq!(eval("[10, 20, 30][-1]", &c), Ok(Value::Int(30)));
    }

    #[test]
    fn context_literal_and_projection() {
        let c = ctx(&[]);
        assert_eq!(eval("{a: 1, b: a + 1}.b", &c), Ok(Value::Int(2)));
        assert_eq!(
            eval("[{x: 1}, {x: 2}].x", &c),
            Ok(Value::List(vec![Value::Int(1), Value::Int(2)]))
        );
    }

    /// #4131: an unknown escape keeps its backslash (feel-scala
    /// `translateEscapes`), so regex classes like `\s` reach the builtins.
    #[test]
    fn unknown_string_escape_keeps_backslash() {
        let c = ctx(&[]);
        let s = |v: &str| Value::Str(v.into());
        assert_eq!(eval(r#"string length("\s")"#, &c), Ok(Value::Int(2)));
        assert_eq!(
            eval(r#"split("ux, security", "\s*,\s*")"#, &c),
            Ok(Value::List(vec![s("ux"), s("security")]))
        );
        assert_eq!(eval(r#"replace("a1b", "\d", "-")"#, &c), Ok(s("a-b")));
        assert_eq!(eval(r#"matches("a b", "a\sb")"#, &c), Ok(Value::Bool(true)));
        // Known escapes still translate.
        assert_eq!(eval(r#""a\\b""#, &c), Ok(s("a\\b")));
        assert_eq!(eval(r#""\n\t\b\f""#, &c), Ok(s("\n\t\u{8}\u{c}")));
    }

    #[test]
    fn builtin_functions() {
        let c = ctx(&[]);
        assert_eq!(eval("count([1, 2, 3])", &c), Ok(Value::Int(3)));
        assert_eq!(eval("sum([1, 2, 3])", &c), Ok(Value::Int(6)));
        assert_eq!(eval("max(3, 7, 2)", &c), Ok(Value::Int(7)));
        assert_eq!(eval(r#"upper case("hi")"#, &c), Ok(Value::Str("HI".into())));
        assert_eq!(eval(r#"string length("hello")"#, &c), Ok(Value::Int(5)));
        assert_eq!(
            eval(r#"contains("banana", "nan")"#, &c),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            eval(r#"list contains([1, 2], 2)"#, &c),
            Ok(Value::Bool(true))
        );
        // A scalar is a singleton list in a list context (DMN; `eval_index`
        // already coerces the same way): `list contains` on one compares
        // against the scalar instead of failing (#1755 — a route variable
        // dereferenced to its single-entry head choice is a bare string).
        assert_eq!(
            eval(r#"list contains("f8", "f8")"#, &c),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            eval(r#"list contains("f8", "f9")"#, &c),
            Ok(Value::Bool(false))
        );
        // `null` is not a list and stays an error, never a silent `false`.
        assert!(eval(r#"list contains(null, "f9")"#, &c).is_err());
        assert_eq!(
            eval(r#"substring("hello", 2, 3)"#, &c),
            Ok(Value::Str("ell".into()))
        );
        assert_eq!(
            eval(r#"matches("abc123", "[a-z]+\\d+")"#, &c),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            eval(r#"replace("banana", "a", "o")"#, &c),
            Ok(Value::Str("bonono".into()))
        );
        assert_eq!(
            eval("sort([3, 1, 2])", &c),
            Ok(Value::List(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3)
            ]))
        );
        assert_eq!(eval("floor(3.7)", &c), Ok(Value::Int(3)));
        assert_eq!(eval("abs(-4)", &c), Ok(Value::Int(4)));
        assert_eq!(eval("odd(3)", &c), Ok(Value::Bool(true)));
    }

    #[test]
    fn from_ai_returns_first_argument_unchanged() {
        // The Camunda agentic `fromAi(value, description, type, ...)` built-in is a
        // declaration, not a computation: the FEEL engine returns `value` verbatim
        // and ignores the metadata arguments. See nanobpm/nano-bpm#1200.
        let mut tool_call = BTreeMap::new();
        tool_call.insert("foo".to_string(), Value::Str("VALUE-FROM-LLM".into()));
        let c = ctx(&[("toolCall", Value::Map(tool_call))]);

        // All documented overloads reduce to the value slot.
        assert_eq!(
            eval(r#"fromAi(toolCall.foo)"#, &c),
            Ok(Value::Str("VALUE-FROM-LLM".into()))
        );
        assert_eq!(
            eval(r#"fromAi(toolCall.foo, "desc")"#, &c),
            Ok(Value::Str("VALUE-FROM-LLM".into()))
        );
        assert_eq!(
            eval(r#"fromAi(toolCall.foo, "desc", "string")"#, &c),
            Ok(Value::Str("VALUE-FROM-LLM".into()))
        );
        assert_eq!(
            eval(r#"fromAi(toolCall.foo, "desc", "string", {})"#, &c),
            Ok(Value::Str("VALUE-FROM-LLM".into()))
        );
        assert_eq!(
            eval(r#"fromAi(toolCall.foo, "desc", "string", {}, {})"#, &c),
            Ok(Value::Str("VALUE-FROM-LLM".into()))
        );
        // A missing value slot resolves to null rather than raising an incident.
        assert_eq!(eval(r#"fromAi(toolCall.missing)"#, &c), Ok(Value::Null));
        // A bare `fromAi()` with no value argument also resolves to null.
        assert_eq!(eval(r#"fromAi()"#, &c), Ok(Value::Null));
        // Named arguments are supported, e.g. fromAi(value: ..., type: ...).
        assert_eq!(
            eval(r#"fromAi(value: toolCall.foo, type: "number")"#, &c),
            Ok(Value::Str("VALUE-FROM-LLM".into()))
        );
    }

    #[test]
    fn named_arguments_and_lambdas() {
        let c = ctx(&[]);
        assert_eq!(
            eval(r#"substring(string: "hello", start position: 2)"#, &c),
            Ok(Value::Str("ello".into()))
        );
        assert_eq!(
            eval("sort([3, 1, 2], function(a, b) a < b)", &c),
            Ok(Value::List(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3)
            ]))
        );
    }

    #[test]
    fn instance_of_checks() {
        let c = ctx(&[("n", Value::Int(3)), ("s", Value::Str("x".into()))]);
        assert_eq!(eval_bool("n instance of number", &c), Ok(true));
        assert_eq!(eval_bool("s instance of number", &c), Ok(false));
        assert_eq!(eval_bool("s instance of string", &c), Ok(true));
    }

    // --- temporal ----------------------------------------------------------

    #[test]
    fn temporal_literals_and_arithmetic() {
        let c = ctx(&[]);
        assert_eq!(
            eval(r#"date("2024-01-15")"#, &c),
            Ok(Value::Str("2024-01-15".into()))
        );
        assert_eq!(
            eval(r#"date("2024-01-31") + duration("P1M")"#, &c),
            Ok(Value::Str("2024-02-29".into()))
        );
        assert_eq!(
            eval(r#"date("2024-12-31") - date("2024-01-01")"#, &c),
            Ok(Value::Str("P365D".into()))
        );
        assert_eq!(
            eval(r#"@"2024-01-01" < @"2024-06-01""#, &c),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            eval(
                r#"date and time("2024-01-01T10:00:00") + duration("PT2H")"#,
                &c
            ),
            Ok(Value::Str("2024-01-01T12:00:00".into()))
        );
        assert_eq!(eval(r#"date("2024-03-15").month"#, &c), Ok(Value::Int(3)));
        assert_eq!(
            eval(r#"day of week(date("2024-01-01"))"#, &c),
            Ok(Value::Str("Monday".into()))
        );
    }

    #[test]
    fn duration_arithmetic() {
        let c = ctx(&[]);
        assert_eq!(
            eval(r#"duration("P1D") + duration("PT12H")"#, &c),
            Ok(Value::Str("P1DT12H".into()))
        );
        assert_eq!(
            eval(r#"duration("P2Y") = duration("P24M")"#, &c),
            Ok(Value::Bool(true))
        );
    }

    #[test]
    fn motivating_cdd_condition() {
        // The standard-FEEL form of the CDD phase-04 gateway guard.
        let docs = Value::List(vec![
            ctx_value(&[("status", Value::Str("APPROVED".into()))]),
            ctx_value(&[("status", Value::Str("REJECTED".into()))]),
        ]);
        let c = ctx(&[("documents", docs)]);
        assert_eq!(
            eval_bool(r#"some d in documents satisfies d.status = "REJECTED""#, &c),
            Ok(true)
        );
    }

    // --- feel-scala parity: new builtins -----------------------------------

    #[test]
    fn interval_before_after_points_and_ranges() {
        let c = ctx(&[]);
        // point / point
        assert_eq!(eval_bool("before(1, 10)", &c), Ok(true));
        assert_eq!(eval_bool("after(10, 1)", &c), Ok(true));
        // point / range
        assert_eq!(eval_bool("before(1, [5..10])", &c), Ok(true));
        assert_eq!(eval_bool("before(5, [5..10])", &c), Ok(false));
        assert_eq!(eval_bool("before(5, (5..10])", &c), Ok(true));
        // range / point
        assert_eq!(eval_bool("before([1..5], 10)", &c), Ok(true));
        assert_eq!(eval_bool("after([11..20], 10)", &c), Ok(true));
        // range / range
        assert_eq!(eval_bool("before([1..5], [6..10])", &c), Ok(true));
        assert_eq!(eval_bool("before([1..5], [5..10])", &c), Ok(false));
        assert_eq!(eval_bool("before([1..5), [5..10])", &c), Ok(true));
    }

    #[test]
    fn interval_meets_overlaps_includes_during() {
        let c = ctx(&[]);
        assert_eq!(eval_bool("meets([1..5], [5..10])", &c), Ok(true));
        assert_eq!(eval_bool("meets([1..5), [5..10])", &c), Ok(false));
        assert_eq!(eval_bool("met by([5..10], [1..5])", &c), Ok(true));
        assert_eq!(eval_bool("overlaps([1..5], [3..8])", &c), Ok(true));
        assert_eq!(eval_bool("overlaps([1..5], [6..8])", &c), Ok(false));
        assert_eq!(eval_bool("overlaps before([1..5], [3..8])", &c), Ok(true));
        assert_eq!(eval_bool("overlaps after([3..8], [1..5])", &c), Ok(true));
        assert_eq!(eval_bool("includes([1..10], 5)", &c), Ok(true));
        assert_eq!(eval_bool("includes([1..10], [4..6])", &c), Ok(true));
        assert_eq!(eval_bool("during(5, [1..10])", &c), Ok(true));
        assert_eq!(eval_bool("during([4..6], [1..10])", &c), Ok(true));
        assert_eq!(eval_bool("finishes(10, [1..10])", &c), Ok(true));
        assert_eq!(eval_bool("finished by([1..10], 10)", &c), Ok(true));
        assert_eq!(eval_bool("starts(1, [1..10])", &c), Ok(true));
        assert_eq!(eval_bool("started by([1..10], 1)", &c), Ok(true));
        assert_eq!(eval_bool("coincides([1..5], [1..5])", &c), Ok(true));
        assert_eq!(eval_bool("coincides([1..5], [2..5])", &c), Ok(false));
    }

    #[test]
    fn interval_dates_are_comparable() {
        let c = ctx(&[]);
        assert_eq!(
            eval_bool(
                r#"before(date("2024-01-01"), [date("2024-02-01")..date("2024-03-01")])"#,
                &c
            ),
            Ok(true)
        );
    }

    #[test]
    fn string_extract_uuid_base64() {
        let c = ctx(&[]);
        assert_eq!(
            eval(r#"extract("references are 1234 and 5678", "[0-9]+")"#, &c),
            Ok(Value::List(vec![
                Value::Str("1234".into()),
                Value::Str("5678".into())
            ]))
        );
        assert_eq!(
            eval(r#"to base64("FEEL")"#, &c),
            Ok(Value::Str("RkVFTA==".into()))
        );
        assert_eq!(
            eval(r#"from base64("RkVFTA==")"#, &c),
            Ok(Value::Str("FEEL".into()))
        );
        // uuid() round-trips through base64 shape: 36 chars with dashes.
        match with_host_env(|| eval("uuid()", &c)) {
            Ok(Value::Str(s)) => {
                assert_eq!(s.len(), 36);
                assert_eq!(s.chars().filter(|&ch| ch == '-').count(), 4);
                assert_eq!(&s[14..15], "4"); // version nibble
            }
            other => panic!("uuid() returned {other:?}"),
        }
    }

    #[test]
    fn numeric_overloads_and_random() {
        let c = ctx(&[]);
        assert_eq!(eval("floor(-1.5, 0)", &c), Ok(Value::Int(-2)));
        assert_eq!(eval("ceiling(1.01, 1)", &c), Ok(Value::Double(1.1)));
        assert_eq!(eval(r#"decimal(1.5, 0, "HALF_UP")"#, &c), Ok(Value::Int(2)));
        assert_eq!(eval(r#"decimal(1.5, 0, "DOWN")"#, &c), Ok(Value::Int(1)));
        assert_eq!(eval(r#"decimal(-1.5, 0, "FLOOR")"#, &c), Ok(Value::Int(-2)));
        match with_host_env(|| eval("random number()", &c)) {
            Ok(Value::Double(d)) => assert!((0.0..1.0).contains(&d)),
            other => panic!("random number() returned {other:?}"),
        }
    }

    #[test]
    fn list_and_context_aliases() {
        let c = ctx(&[]);
        assert_eq!(eval("and([true, true, false])", &c), Ok(Value::Bool(false)));
        assert_eq!(eval("or([false, true])", &c), Ok(Value::Bool(true)));
        assert_eq!(
            eval(r#"put({x: 1}, "y", 2)"#, &c),
            Ok(ctx_value(&[("x", Value::Int(1)), ("y", Value::Int(2))]))
        );
        assert_eq!(
            eval(r#"put all({x: 1}, {y: 2})"#, &c),
            Ok(ctx_value(&[("x", Value::Int(1)), ("y", Value::Int(2))]))
        );
    }

    #[test]
    fn boolean_assert() {
        let c = ctx(&[("x", Value::Int(7))]);
        assert_eq!(eval("assert(x, x > 0)", &c), Ok(Value::Int(7)));
        assert!(eval("assert(x, x > 100)", &c).is_err());
        assert!(eval(r#"assert(x, false, "must be set")"#, &c).is_err());
    }

    fn ctx_value(pairs: &[(&str, Value)]) -> Value {
        Value::Map(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }
}
