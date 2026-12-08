//! The FEEL evaluator: walks an [`ast::Node`] tree producing a [`FeelVal`].

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::rc::Rc;

use super::ast::{BinOp, CallArgs, Node, Quantifier, RangeNode};
use super::builtins;
use super::error::FeelError;
use super::temporal::{Date, DateTime, DtDuration, Time, YmDuration};
use super::value::{FeelVal, Func, Range};
use crate::model::Value;

/// Deepest evaluation nesting (AST depth plus user-function call depth) one
/// evaluation may reach (#2301). Exceeding it is a typed [`FeelError`].
pub const MAX_EVAL_DEPTH: usize = 160;

/// Evaluation steps (node visits plus iteration items) one evaluation may
/// spend (#2301).
pub const MAX_EVAL_STEPS: u64 = 5_000_000;

/// Elements one evaluation may allocate (#2301): list items produced by
/// iteration, list literals and builtins, plus characters of strings built by
/// concatenation and builtins.
pub const MAX_EVAL_ELEMENTS: u64 = 10_000_000;

/// The per-evaluation resource budget. It travels with the evaluation across
/// user-function calls (which build a fresh [`Ctx`]), so recursion through
/// lambdas cannot reset it.
#[derive(Default, Debug)]
pub struct Budget {
    depth: usize,
    steps: u64,
    elements: u64,
    /// Set once any budget limit fires. Budget errors are terminal: a caller
    /// that otherwise falls back on an evaluation error (the filter-index
    /// probe) must check this and propagate instead of suppressing (#2301).
    exhausted: bool,
}

impl Budget {
    fn enter(&mut self) -> Result<(), FeelError> {
        self.depth = self.depth.saturating_add(1);
        if self.depth > MAX_EVAL_DEPTH {
            self.exhausted = true;
            return Err(FeelError(format!(
                "evaluation exceeded the maximum depth of {MAX_EVAL_DEPTH} \
                 (nesting or recursive function calls)"
            )));
        }
        self.step()
    }

    /// Allocated elements charged so far (tests pin exact charges, #2604).
    #[cfg(test)]
    pub(crate) fn elements(&self) -> u64 {
        self.elements
    }

    /// Whether a budget limit has fired during this evaluation, or (under
    /// the #2608 stamp) a builtin marked the shared pool spent, so every
    /// caller that suppresses errors propagates at once instead of letting
    /// an enclosing loop re-run the over-limit work (#2650 review).
    pub(crate) fn is_exhausted(&self) -> bool {
        self.exhausted || shared_budget_exhausted()
    }

    fn leave(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn step(&mut self) -> Result<(), FeelError> {
        self.steps = self.steps.saturating_add(1);
        if self.steps > MAX_EVAL_STEPS {
            self.exhausted = true;
            return Err(FeelError(format!(
                "evaluation exceeded its budget of {MAX_EVAL_STEPS} steps"
            )));
        }
        Ok(())
    }

    /// The steps still available before the step budget fires.
    pub(crate) fn remaining_steps(&self) -> u64 {
        MAX_EVAL_STEPS.saturating_sub(self.steps)
    }

    /// Charges `n` units of work done outside node visits (a builtin's
    /// comparison scan) to the shared step budget (#2301).
    pub(crate) fn work(&mut self, n: usize) -> Result<(), FeelError> {
        self.steps = self
            .steps
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        if self.steps > MAX_EVAL_STEPS {
            self.exhausted = true;
            return Err(FeelError(format!(
                "evaluation exceeded its budget of {MAX_EVAL_STEPS} steps"
            )));
        }
        Ok(())
    }

    /// [`Budget::charge_copies`] over a scope frame, also charging the bytes
    /// of its owned keys, which are copied with it (#2301).
    pub(crate) fn charge_frame(
        &mut self,
        frame: &BTreeMap<String, FeelVal>,
    ) -> Result<(), FeelError> {
        self.charge(key_bytes(frame))?;
        self.charge_copies(frame.values())
    }

    /// Charges the full size of an engine variable about to be converted
    /// into a [`FeelVal`] (#2301), rejecting one nested deeper than
    /// [`MAX_VALUE_DEPTH`] *before* the recursive clone/conversion runs, so a
    /// deeply nested input cannot overflow the stack. Iterative, and it stops
    /// once the remaining budget is spent.
    pub(crate) fn charge_base(&mut self, v: &Value) -> Result<(), FeelError> {
        let remaining = MAX_EVAL_ELEMENTS.saturating_sub(self.elements);
        // The root is one element; nested nodes are paid for by their
        // parent's slot count.
        let mut total: u64 = 1;
        walk_base(v, MAX_VALUE_DEPTH, |cur, _| {
            total = total.saturating_add(base_node_cost(cur));
            total <= remaining
        })
        .map_err(|()| {
            // Terminal only under the #2608 stamp: older stamps keep a
            // depth error suppressible (replica parity, #2650 review).
            self.exhausted |= super::env::shared_eval_budget();
            value_too_deep()
        })?;
        self.charge(usize::try_from(total).unwrap_or(usize::MAX))
    }

    pub(crate) fn charge(&mut self, n: usize) -> Result<(), FeelError> {
        self.elements = self
            .elements
            .saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        if self.elements > MAX_EVAL_ELEMENTS {
            self.exhausted = true;
            return Err(FeelError(format!(
                "evaluation exceeded its budget of {MAX_EVAL_ELEMENTS} allocated elements"
            )));
        }
        Ok(())
    }

    /// Charges the size of a freshly built value: a list's items or a
    /// string's characters.
    fn charge_value(&mut self, v: &FeelVal) -> Result<(), FeelError> {
        match v {
            FeelVal::List(items) => self.charge(items.len()),
            FeelVal::Str(s) => self.charge(s.len()),
            _ => Ok(()),
        }
    }

    /// Charges the full recursive size of a value about to be deep-copied
    /// (#2301): every nested list item / context entry / range node plus
    /// string bytes. It also rejects a value nested deeper than
    /// [`MAX_VALUE_DEPTH`], so composing deep values through variable
    /// references cannot grow a tree whose recursive clone/drop overflows the
    /// stack. The walk is iterative and stops once the remaining budget is
    /// spent, so its own cost is bounded by the budget it charges.
    pub(crate) fn charge_copy(&mut self, v: &FeelVal) -> Result<(), FeelError> {
        self.charge_copies(std::iter::once(v))
    }

    /// [`Budget::charge_copy`] over several roots (a scope frame's values).
    pub(crate) fn charge_copies<'v>(
        &mut self,
        roots: impl DoubleEndedIterator<Item = &'v FeelVal> + Clone,
    ) -> Result<(), FeelError> {
        let remaining = MAX_EVAL_ELEMENTS.saturating_sub(self.elements);
        // Every copied root is itself an allocated element (a frame or
        // closure entry), whatever its payload — a scalar or function root
        // still costs one map/list slot, all charged up front. Nested nodes
        // are paid for by their parent's slot count. Roots are walked last
        // first, as the original LIFO walk did, so which limit fires first
        // (and so the persisted incident reason) is unchanged (#2604).
        let mut total: u64 = u64::try_from(roots.clone().count()).unwrap_or(u64::MAX);
        for root in roots.rev() {
            let mut within = true;
            walk_feel(root, MAX_VALUE_DEPTH, |cur, _| {
                total = total.saturating_add(feel_node_cost(cur));
                within = total <= remaining;
                within
            })
            .map_err(|()| {
                // Terminal only under the #2608 stamp: older stamps keep a
                // depth error suppressible (replica parity, #2650 review).
                self.exhausted |= super::env::shared_eval_budget();
                value_too_deep()
            })?;
            if !within {
                break;
            }
        }
        self.charge(usize::try_from(total).unwrap_or(usize::MAX))
    }
}

/// What copying one [`FeelVal`] node allocates beyond its own slot (which
/// its parent pays for): its children's slots, owned key / parameter bytes,
/// and string bytes (#2301).
fn feel_node_cost(v: &FeelVal) -> u64 {
    let n = |x: usize| u64::try_from(x).unwrap_or(u64::MAX);
    match v {
        FeelVal::List(items) => n(items.len()),
        // Keys are owned strings copied with the context.
        FeelVal::Context(m) => n(m.len()).saturating_add(n(key_bytes(m))),
        FeelVal::Range(_) => 1,
        FeelVal::Str(s) => n(s.len()),
        // A closure's captured frame is part of the value: it nests (closures
        // capturing closures) and is dropped recursively, so it is charged
        // and depth-bounded like a context; parameter names are owned too.
        FeelVal::Function(Func::Lambda {
            params, closure, ..
        }) => n(closure.len())
            .saturating_add(n(key_bytes(closure)))
            .saturating_add(n(param_bytes(params))),
        _ => 0,
    }
}

/// [`feel_node_cost`] for an engine [`Value`] node.
fn base_node_cost(v: &Value) -> u64 {
    let n = |x: usize| u64::try_from(x).unwrap_or(u64::MAX);
    match v {
        Value::List(items) => n(items.len()),
        Value::Map(m) => n(m.len()).saturating_add(n(key_bytes(m))),
        Value::Str(s) => n(s.len()),
        _ => 0,
    }
}

/// The children still to visit at one open nesting level of a [`FeelVal`].
enum FeelKids<'a> {
    List(std::iter::Rev<std::slice::Iter<'a, FeelVal>>),
    Map(std::iter::Rev<std::collections::btree_map::Values<'a, String, FeelVal>>),
    Pair(Option<&'a FeelVal>, Option<&'a FeelVal>),
}

impl<'a> FeelKids<'a> {
    fn of(v: &'a FeelVal) -> Option<Self> {
        match v {
            FeelVal::List(items) => Some(FeelKids::List(items.iter().rev())),
            FeelVal::Context(m) => Some(FeelKids::Map(m.values().rev())),
            FeelVal::Range(r) => Some(FeelKids::Pair(r.start.as_ref(), r.end.as_ref())),
            FeelVal::Function(Func::Lambda { closure, .. }) => {
                Some(FeelKids::Map(closure.values().rev()))
            }
            _ => None,
        }
    }

    fn next(&mut self) -> Option<&'a FeelVal> {
        match self {
            FeelKids::List(it) => it.next(),
            FeelKids::Map(it) => it.next(),
            FeelKids::Pair(a, b) => b.take().or_else(|| a.take()),
        }
    }
}

/// Visits `root` and every nested value depth-first — children last first,
/// the order of the original LIFO walk, so error precedence between the
/// depth and element limits is preserved (#2604) — calling `visit` with each
/// node and its depth until it returns `false`. `Err(())` once a node sits deeper than
/// `max_depth` (the root is depth 1). The walk keeps one child iterator per
/// open nesting level, so its scratch is bounded by `max_depth` frames
/// whatever the value's width: a wide, shallow value costs no scratch
/// proportional to its breadth (#2604).
pub(crate) fn walk_feel<'a>(
    root: &'a FeelVal,
    max_depth: usize,
    mut visit: impl FnMut(&'a FeelVal, usize) -> bool,
) -> Result<(), ()> {
    reset_peak();
    if max_depth == 0 {
        return Err(());
    }
    if !visit(root, 1) {
        return Ok(());
    }
    let mut stack: Vec<FeelKids<'a>> = Vec::new();
    stack.extend(FeelKids::of(root));
    note_peak(stack.len());
    while let Some(top) = stack.last_mut() {
        match top.next() {
            None => {
                stack.pop();
            }
            Some(child) => {
                // The child sits at depth `stack.len() + 1`.
                if stack.len() >= max_depth {
                    return Err(());
                }
                if !visit(child, stack.len().saturating_add(1)) {
                    return Ok(());
                }
                stack.extend(FeelKids::of(child));
                note_peak(stack.len());
            }
        }
    }
    Ok(())
}

/// The children still to visit at one open nesting level of a [`Value`].
enum BaseKids<'a> {
    List(std::iter::Rev<std::slice::Iter<'a, Value>>),
    Map(std::iter::Rev<std::collections::btree_map::Values<'a, String, Value>>),
}

impl<'a> BaseKids<'a> {
    fn of(v: &'a Value) -> Option<Self> {
        match v {
            Value::List(items) => Some(BaseKids::List(items.iter().rev())),
            Value::Map(m) => Some(BaseKids::Map(m.values().rev())),
            _ => None,
        }
    }

    fn next(&mut self) -> Option<&'a Value> {
        match self {
            BaseKids::List(it) => it.next(),
            BaseKids::Map(it) => it.next(),
        }
    }
}

/// [`walk_feel`] over an engine [`Value`]: same order, depth rule and
/// depth-bounded scratch (#2604).
fn walk_base<'a>(
    root: &'a Value,
    max_depth: usize,
    mut visit: impl FnMut(&'a Value, usize) -> bool,
) -> Result<(), ()> {
    reset_peak();
    if max_depth == 0 {
        return Err(());
    }
    if !visit(root, 1) {
        return Ok(());
    }
    let mut stack: Vec<BaseKids<'a>> = Vec::new();
    stack.extend(BaseKids::of(root));
    note_peak(stack.len());
    while let Some(top) = stack.last_mut() {
        match top.next() {
            None => {
                stack.pop();
            }
            Some(child) => {
                if stack.len() >= max_depth {
                    return Err(());
                }
                if !visit(child, stack.len().saturating_add(1)) {
                    return Ok(());
                }
                stack.extend(BaseKids::of(child));
                note_peak(stack.len());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// Peak scratch frames of the last value walk on this thread, so tests
    /// can pin that the walk's scratch tracks depth, not width (#2604).
    static WALK_PEAK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn note_peak(frames: usize) {
    WALK_PEAK.with(|p| p.set(p.get().max(frames)));
}

#[cfg(not(test))]
fn note_peak(_frames: usize) {}

#[cfg(test)]
fn reset_peak() {
    WALK_PEAK.with(|p| p.set(0));
}

#[cfg(not(test))]
fn reset_peak() {}

/// Peak scratch frames of the last value walk on this thread (#2604).
#[cfg(test)]
pub(crate) fn last_walk_peak() -> usize {
    WALK_PEAK.with(std::cell::Cell::get)
}

/// Total bytes of a map's owned keys.
fn key_bytes<V>(m: &BTreeMap<String, V>) -> usize {
    m.keys().fold(0usize, |acc, k| acc.saturating_add(k.len()))
}

/// Total bytes of a lambda's owned parameter names.
fn param_bytes(params: &[String]) -> usize {
    params
        .iter()
        .fold(0usize, |acc, p| acc.saturating_add(p.len()))
}

/// Deepest value nesting (list / context / range levels) a value may have
/// when it is copied (#2301). Values only nest deeper than the AST through
/// composition by reference, and every such reference is charged through
/// [`Budget::charge_copy`], which enforces this bound.
pub const MAX_VALUE_DEPTH: usize = 512;

pub(crate) fn value_too_deep() -> FeelError {
    FeelError(format!(
        "value nesting exceeds the maximum depth of {MAX_VALUE_DEPTH}"
    ))
}

/// The nesting depth of `v`, or `None` once it exceeds `limit`. Iterative,
/// and its cost is bounded by the size of the value it inspects.
pub(crate) fn value_depth_within(v: &FeelVal, limit: usize) -> Option<usize> {
    let mut max = 0usize;
    walk_feel(v, limit, |_, d| {
        max = max.max(d);
        true
    })
    .ok()?;
    Some(max)
}

/// A lexical scope: a stack of frames over the engine's base variable map.
pub struct Ctx<'a> {
    base: &'a BTreeMap<String, Value>,
    scopes: Vec<BTreeMap<String, FeelVal>>,
    pub(crate) budget: Budget,
}

impl<'a> Ctx<'a> {
    pub fn new(base: &'a BTreeMap<String, Value>) -> Ctx<'a> {
        Ctx {
            base,
            scopes: Vec::new(),
            budget: Budget::default(),
        }
    }

    /// Whether `name` is bound, without copying its value (#2301).
    fn is_bound(&self, name: &str) -> bool {
        self.scopes.iter().any(|f| f.contains_key(name)) || self.base.contains_key(name)
    }

    /// Looks up a variable reference being evaluated: a value
    /// held in a local scope (a context entry, a `for` binding, a lambda
    /// parameter) is charged its full recursive size before it is
    /// deep-copied, so `{a: [1], b: [a,a], c: [b,b], …}` cannot double its
    /// memory per entry under the element budget (#2301).
    fn lookup_charged(&mut self, name: &str) -> Result<Option<FeelVal>, FeelError> {
        for frame in self.scopes.iter().rev() {
            if let Some(v) = frame.get(name) {
                self.budget.charge_copy(v)?;
                return Ok(Some(v.clone()));
            }
        }
        // A base variable is converted (copied) on every read: charge it the
        // same way, so `for i in 1..n return s` over a large input `s` cannot
        // retain n copies under the element budget (#2301).
        match self.base.get(name) {
            Some(v) => {
                // Charge and depth-check the borrowed value before the
                // recursive clone/conversion can overflow the stack.
                self.budget.charge_base(v)?;
                Ok(Some(FeelVal::from_value(v.clone())))
            }
            None => Ok(None),
        }
    }

    fn push(&mut self, frame: BTreeMap<String, FeelVal>) {
        self.scopes.push(frame);
    }

    fn pop(&mut self) {
        self.scopes.pop();
    }
}

/// Refuses an expression source longer than the element budget before it is
/// lexed, so an oversized expression costs no more than an evaluation may
/// allocate (#2390).
pub(crate) fn check_source_len(src: &str) -> Result<(), FeelError> {
    if !super::env::bounded() {
        return Ok(());
    }
    let mut budget = Budget::default();
    budget.charge(src.len())
}

/// [`check_source_len`] plus the cumulative charge of `src` to the shared
/// pool. Called exactly once per expression, from `feel::lex` — never from
/// the lexer, which re-checks the stripped source and would double-charge it.
pub(crate) fn charge_source(src: &str) -> Result<(), FeelError> {
    if let Err(e) = check_source_len(src) {
        mark_shared_exhausted();
        return Err(e);
    }
    if !super::env::shared_eval_budget() {
        return Ok(());
    }
    // Under a shared budget the sources of all its evaluations are charged
    // cumulatively: a unary-test list split into many short fragments, or
    // the wrapper expressions built around them, cannot each pass the
    // per-expression check alone (#2608).
    charge_shared_source(u64::try_from(src.len()).unwrap_or(u64::MAX))
}

/// Charges `n` source bytes scanned outside the lexer (e.g. the skipped tail
/// of a split unary-test list) to the shared source budget, if one is
/// installed (#2608).
pub(crate) fn charge_shared_source(n: u64) -> Result<(), FeelError> {
    if !super::env::shared_eval_budget() {
        return Ok(());
    }
    SHARED.with(|s| match s.get() {
        Some(mut pool) => {
            pool.source = pool.source.saturating_add(n);
            s.set(Some(pool));
            if pool.source > MAX_EVAL_ELEMENTS {
                pool.exhausted = true;
                s.set(Some(pool));
                return Err(FeelError(format!(
                    "the expressions of one evaluation exceeded the budget of \
                     {MAX_EVAL_ELEMENTS} source bytes"
                )));
            }
            Ok(())
        }
        None => Ok(()),
    })
}

/// The budget shared by every FEEL evaluation run inside
/// [`with_shared_budget`] (#2608).
#[derive(Clone, Copy, Default)]
struct SharedPool {
    /// Steps spent so far by the evaluations of the shared scope.
    steps: u64,
    /// Expression source bytes lexed so far.
    source: u64,
    /// Elements allocated or copied so far (variable reads, built values).
    /// Shared like `steps`, so re-reading a large variable in every rule
    /// cannot copy unbounded data while spending only a few steps (#2608).
    elements: u64,
    /// Sticky: set once any budget limit (steps, source bytes, allocation,
    /// depth) fired inside the shared scope, so a caller that falls back on
    /// ordinary evaluation errors can tell a budget failure apart even when
    /// it did not exhaust the cumulative counters (#2608).
    exhausted: bool,
}

/// Marks the installed shared budget (if any) as spent.
pub(crate) fn mark_shared_exhausted() {
    SHARED.with(|s| {
        if let Some(mut pool) = s.get() {
            pool.exhausted = true;
            s.set(Some(pool));
        }
    });
}

/// Refuses a raw entry that would not fit in the shared source budget still
/// available, *before* the caller copies or splits it. Charges nothing: the
/// pieces are charged as they are lexed, so the entry is not counted twice
/// (#2608).
pub(crate) fn check_shared_source_headroom(len: usize) -> Result<(), FeelError> {
    if !super::env::shared_eval_budget() {
        return Ok(());
    }
    let len = u64::try_from(len).unwrap_or(u64::MAX);
    let fits = SHARED.with(|s| match s.get() {
        Some(pool) => pool.source.saturating_add(len) <= MAX_EVAL_ELEMENTS,
        None => len <= MAX_EVAL_ELEMENTS,
    });
    if fits {
        return Ok(());
    }
    mark_shared_exhausted();
    Err(FeelError(format!(
        "the expressions of one evaluation exceeded the budget of \
         {MAX_EVAL_ELEMENTS} source bytes"
    )))
}

thread_local! {
    static SHARED: std::cell::Cell<Option<SharedPool>> = const { std::cell::Cell::new(None) };
}

/// Runs `f` with one step budget and one source-length budget shared by all
/// the FEEL evaluations it makes (#2608). A decision evaluation runs many
/// independent expressions (inputs, every rule's unary tests and outputs,
/// output value lists); without this each would get a fresh
/// [`MAX_EVAL_STEPS`], so the total work grew with the number of rules.
/// Only `SharedEvalBudget` environments install it: under an older stamp
/// (an entry the previous release may also apply) no pool exists, so every
/// shared charge is a no-op and the evaluation keeps that release's
/// semantics exactly.
pub(crate) fn with_shared_budget<R>(f: impl FnOnce() -> R) -> R {
    struct Restore(Option<SharedPool>);
    impl Drop for Restore {
        fn drop(&mut self) {
            SHARED.with(|s| s.set(self.0));
        }
    }
    if !super::env::shared_eval_budget() {
        return f();
    }
    let prev = SHARED.with(|s| s.replace(Some(SharedPool::default())));
    let _restore = Restore(prev);
    f()
}

/// Charges `n` steps of work done outside FEEL (e.g. a DMN hit policy's
/// priority comparisons) to the shared step budget, if one is installed.
/// Steps left in the shared pool (`u64::MAX` when none is installed), so a
/// caller can cap a sizing walk before charging it (#2608).
pub(crate) fn shared_steps_remaining() -> u64 {
    if !super::env::shared_eval_budget() {
        return u64::MAX;
    }
    SHARED.with(|s| match s.get() {
        Some(pool) => MAX_EVAL_STEPS.saturating_sub(pool.steps),
        None => u64::MAX,
    })
}

pub(crate) fn charge_shared_steps(n: u64) -> Result<(), FeelError> {
    if !super::env::shared_eval_budget() {
        return Ok(());
    }
    SHARED.with(|s| match s.get() {
        Some(mut pool) => {
            pool.steps = pool.steps.saturating_add(n);
            s.set(Some(pool));
            if pool.steps > MAX_EVAL_STEPS {
                pool.exhausted = true;
                s.set(Some(pool));
                return Err(FeelError(format!(
                    "evaluation exceeded its budget of {MAX_EVAL_STEPS} steps"
                )));
            }
            Ok(())
        }
        None => Ok(()),
    })
}

/// Whether the shared budget installed by [`with_shared_budget`] is spent,
/// so a caller that otherwise falls back on an evaluation error can
/// propagate it instead of suppressing a budget error (#2608).
pub(crate) fn shared_budget_exhausted() -> bool {
    SHARED.with(|s| {
        s.get().is_some_and(|p| {
            p.exhausted
                || p.steps > MAX_EVAL_STEPS
                || p.source > MAX_EVAL_ELEMENTS
                || p.elements > MAX_EVAL_ELEMENTS
        })
    })
}

/// Evaluates a parsed expression against the engine's variables.
pub fn evaluate(node: &Node, base: &BTreeMap<String, Value>) -> Result<FeelVal, FeelError> {
    let mut ctx = Ctx::new(base);
    let shared = if super::env::shared_eval_budget() {
        SHARED.with(|s| s.get())
    } else {
        None
    };
    let Some(pool) = shared else {
        return eval_node(node, &mut ctx);
    };
    // Continue from the steps the shared scope has already spent, and hand
    // the total back, so the step limit applies to the whole scope (#2608).
    ctx.budget.steps = pool.steps;
    ctx.budget.elements = pool.elements;
    let result = eval_node(node, &mut ctx);
    let steps = ctx.budget.steps;
    let elements = ctx.budget.elements;
    let exhausted = ctx.budget.is_exhausted();
    SHARED.with(|s| {
        if let Some(mut cur) = s.get() {
            cur.steps = cur.steps.max(steps);
            cur.elements = cur.elements.max(elements);
            cur.exhausted |= exhausted;
            s.set(Some(cur));
        }
    });
    // Fail closed: a success that left the shared pool spent (e.g. a nested
    // probe that suppressed a budget error) must not escape (#2608).
    if result.is_ok() && shared_budget_exhausted() {
        return Err(FeelError(
            "evaluation exceeded its shared resource budget".to_string(),
        ));
    }
    result
}

/// Evaluates one node under the evaluation [`Budget`]: every visit costs a
/// step and one level of depth for its duration.
fn eval_node(node: &Node, ctx: &mut Ctx) -> Result<FeelVal, FeelError> {
    ctx.budget.enter()?;
    let result = eval_node_inner(node, ctx);
    ctx.budget.leave();
    result
}

fn eval_node_inner(node: &Node, ctx: &mut Ctx) -> Result<FeelVal, FeelError> {
    match node {
        Node::Null => Ok(FeelVal::Null),
        Node::BoolLit(b) => Ok(FeelVal::Bool(*b)),
        Node::NumLit(v, is_int) => Ok(if *is_int {
            FeelVal::Int(*v as i64)
        } else {
            FeelVal::num(*v)
        }),
        Node::StrLit(s) => {
            // Each visit clones the literal: charge its bytes first (#2301).
            ctx.budget.charge(s.len())?;
            Ok(FeelVal::Str(s.clone()))
        }
        Node::AtLit(s) => builtins::parse_temporal(s)
            .ok_or_else(|| FeelError(format!("invalid temporal literal @\"{s}\""))),
        Node::Var(name) => Ok(ctx.lookup_charged(name)?.unwrap_or_else(|| {
            if name == "camunda" {
                // #1296 / Camunda 8.10: a `camunda.secrets.<name>` reference
                // is a TRUSTED secret pointer. It is never resolved during
                // FEEL evaluation (upstream resolves it at job activation);
                // instead the path evaluates to its own reference text,
                // mirroring Zeebe's `SecretReferenceEvaluationContext`, so
                // the reference string — never a secret value — is what
                // travels onward. The `secrets` member is a sentinel builtin
                // marker that `member` maps to the reference text.
                FeelVal::Context(BTreeMap::from([(
                    "secrets".to_string(),
                    FeelVal::Function(Func::Builtin("camunda.secrets")),
                )]))
            } else if builtins::is_builtin(name) {
                FeelVal::Function(Func::Builtin(builtins::canonical(name)))
            } else {
                FeelVal::Null
            }
        })),
        Node::Member(obj, name) => {
            let v = eval_node(obj, ctx)?;
            member(v, name, &mut ctx.budget)
        }
        Node::Index(obj, idx) => eval_index(obj, idx, ctx),
        Node::Neg(inner) => {
            let v = eval_node(inner, ctx)?;
            match v {
                FeelVal::Int(i) => Ok(FeelVal::num(-(i as f64))),
                FeelVal::Double(d) => Ok(FeelVal::num(-d)),
                // Overflow is an ill-typed result: `null` (#2301).
                FeelVal::YmDur(d) => Ok(d
                    .months
                    .checked_neg()
                    .map_or(FeelVal::Null, |m| FeelVal::YmDur(YmDuration::new(m)))),
                FeelVal::DtDur(d) => Ok(d
                    .nanos
                    .checked_neg()
                    .map_or(FeelVal::Null, |n| FeelVal::DtDur(DtDuration::from_nanos(n)))),
                // An ill-typed operand is a suppressed failure: `null` (#1392).
                _ => Ok(FeelVal::Null),
            }
        }
        Node::Not(inner) => match eval_node(inner, ctx)? {
            FeelVal::Bool(b) => Ok(FeelVal::Bool(!b)),
            // `null` and an ill-typed operand both yield `null` (#1392).
            _ => Ok(FeelVal::Null),
        },
        Node::Bin(op, lhs, rhs) => eval_binary(*op, lhs, rhs, ctx),
        Node::List(items) => {
            ctx.budget.charge(items.len())?;
            // A plain loop, not an iterator chain: nested list literals recurse
            // through here, and every adaptor frame adds native stack per level.
            let mut values = Vec::with_capacity(items.len());
            for n in items {
                values.push(eval_node(n, ctx)?);
            }
            Ok(FeelVal::List(values))
        }
        Node::Context(entries) => {
            let mut map = BTreeMap::new();
            ctx.push(BTreeMap::new());
            for (key, value_node) in entries {
                // The key is stored twice (result map and scope frame).
                ctx.budget.charge(key.len().saturating_mul(2))?;
                let v = eval_node(value_node, ctx)?;
                map.insert(key.clone(), v.clone());
                if let Some(scope) = ctx.scopes.last_mut() {
                    scope.insert(key.clone(), v);
                }
            }
            ctx.pop();
            Ok(FeelVal::Context(map))
        }
        Node::If(cond, then, otherwise) => match eval_node(cond, ctx)? {
            FeelVal::Bool(true) => eval_node(then, ctx),
            // Any non-`true` condition (false, null, a non-boolean) takes the
            // else branch, as feel-scala does (#1393).
            _ => eval_node(otherwise, ctx),
        },
        Node::For(clauses, body) => {
            let mut out = Vec::new();
            eval_for(clauses, body, ctx, &mut BTreeMap::new(), &mut out)?;
            Ok(FeelVal::List(out))
        }
        Node::Quant(q, clauses, body) => eval_quant(*q, clauses, body, ctx),
        Node::Between(x, lo, hi) => {
            let xv = eval_node(x, ctx)?;
            let lov = eval_node(lo, ctx)?;
            let hiv = eval_node(hi, ctx)?;
            // An incomparable bound (incl. `null`) is a suppressed failure.
            Ok(match (compare(&xv, &lov), compare(&xv, &hiv)) {
                (Some(lo), Some(hi)) => FeelVal::Bool(lo.is_ge() && hi.is_le()),
                _ => FeelVal::Null,
            })
        }
        Node::In(x, rhs) => {
            let xv = eval_node(x, ctx)?;
            let rv = eval_node(rhs, ctx)?;
            in_test(&xv, &rv, &mut ctx.budget)
        }
        Node::InstanceOf(x, ty) => {
            let xv = eval_node(x, ctx)?;
            Ok(FeelVal::Bool(instance_of(&xv, ty)))
        }
        Node::FuncDef(params, body) => {
            // Capturing deep-copies every in-scope value: charge it (#2301).
            ctx.budget
                .charge_copies(ctx.scopes.iter().flat_map(|f| f.values()))?;
            // ... plus the captured keys and the copied parameter names.
            for frame in &ctx.scopes {
                ctx.budget.charge(key_bytes(frame))?;
            }
            ctx.budget.charge(param_bytes(params))?;
            let mut closure = BTreeMap::new();
            for frame in &ctx.scopes {
                for (k, v) in frame {
                    closure.insert(k.clone(), v.clone());
                }
            }
            Ok(FeelVal::Function(Func::Lambda {
                params: params.clone(),
                // Closures share the parsed body: no per-closure AST copy (#2301).
                body: Rc::clone(body),
                closure: Rc::new(closure),
            }))
        }
        Node::Range(r) => eval_range(r, ctx),
        Node::Call(callee, args) => eval_call(callee, args, ctx),
    }
}

fn eval_range(r: &RangeNode, ctx: &mut Ctx) -> Result<FeelVal, FeelError> {
    let start = match &r.start {
        Some(n) => Some(eval_node(n, ctx)?),
        None => None,
    };
    let end = match &r.end {
        Some(n) => Some(eval_node(n, ctx)?),
        None => None,
    };
    Ok(FeelVal::Range(Box::new(Range {
        start,
        start_inclusive: r.start_inclusive,
        end,
        end_inclusive: r.end_inclusive,
    })))
}

fn eval_for(
    clauses: &[(String, Node)],
    body: &Node,
    ctx: &mut Ctx,
    frame: &mut BTreeMap<String, FeelVal>,
    out: &mut Vec<FeelVal>,
) -> Result<(), FeelError> {
    if clauses.is_empty() {
        ctx.budget.charge_frame(frame)?;
        ctx.push(frame.clone());
        let v = eval_node(body, ctx);
        ctx.pop();
        ctx.budget.charge(1)?;
        out.push(v?);
        return Ok(());
    }
    let Some(((name, source), rest)) = clauses.split_first() else {
        return Ok(());
    };
    ctx.budget.charge_frame(frame)?;
    ctx.push(frame.clone());
    let source = eval_node(source, ctx);
    ctx.pop();
    for item in Iterable::new(source?) {
        ctx.budget.step()?;
        frame.insert(name.clone(), item);
        // Each clause recurses once: charge it to the depth budget so a long
        // flat clause list cannot overflow the stack (#2301).
        ctx.budget.enter()?;
        let r = eval_for(rest, body, ctx, frame, out);
        ctx.budget.leave();
        r?;
    }
    frame.remove(name);
    Ok(())
}

fn eval_quant(
    q: Quantifier,
    clauses: &[(String, Node)],
    body: &Node,
    ctx: &mut Ctx,
) -> Result<FeelVal, FeelError> {
    let mut results = Vec::new();
    eval_for(clauses, body, ctx, &mut BTreeMap::new(), &mut results)?;
    let outcome = match q {
        Quantifier::Some => results.iter().any(|v| v == &FeelVal::Bool(true)),
        Quantifier::Every => results.iter().all(|v| v == &FeelVal::Bool(true)),
    };
    Ok(FeelVal::Bool(outcome))
}

/// An iteration source (#2301): lists iterate their items; a range of integers
/// yields its inclusive sequence **lazily** (so `for i in 1..1000000000` costs
/// budget per item, never a billion-element allocation up front); anything
/// else yields itself.
enum Iterable {
    Items(std::vec::IntoIter<FeelVal>),
    /// The next integer to yield, the last one, and the direction.
    Ints {
        next: Option<i64>,
        last: i64,
        descending: bool,
    },
}

impl Iterable {
    fn new(v: FeelVal) -> Iterable {
        match v {
            FeelVal::List(items) => Iterable::Items(items.into_iter()),
            FeelVal::Range(r) => match (&r.start, &r.end) {
                (Some(FeelVal::Int(a)), Some(FeelVal::Int(b))) => Iterable::Ints {
                    next: Some(*a),
                    last: *b,
                    descending: a > b,
                },
                _ => Iterable::Items(vec![FeelVal::Range(r)].into_iter()),
            },
            other => Iterable::Items(vec![other].into_iter()),
        }
    }
}

impl Iterator for Iterable {
    type Item = FeelVal;

    fn next(&mut self) -> Option<FeelVal> {
        match self {
            Iterable::Items(items) => items.next(),
            Iterable::Ints {
                next,
                last,
                descending,
            } => {
                let current = (*next)?;
                *next = if current == *last {
                    None
                } else if *descending {
                    current.checked_sub(1)
                } else {
                    current.checked_add(1)
                };
                Some(FeelVal::Int(current))
            }
        }
    }
}

fn eval_index(obj: &Node, idx: &Node, ctx: &mut Ctx) -> Result<FeelVal, FeelError> {
    let target = eval_node(obj, ctx)?;
    let mut list = match target {
        FeelVal::List(items) => items,
        // A scalar behaves like a singleton list under a filter.
        other => vec![other],
    };
    // An index expression that resolves to a number in the current scope selects
    // a 1-based element (negative counts from the end). Otherwise it is a
    // boolean filter evaluated per element, with the item's own bindings in
    // scope.
    let probe = eval_node(idx, ctx);
    if probe.is_err() && ctx.budget.is_exhausted() {
        return probe;
    }
    if let Ok(n) = probe {
        if let Some(f) = n.as_f64() {
            let len = i64::try_from(list.len()).unwrap_or(i64::MAX);
            let i = f as i64;
            let resolved = if i > 0 {
                i.saturating_sub(1)
            } else if i < 0 {
                len.saturating_add(i)
            } else {
                return Ok(FeelVal::Null);
            };
            return Ok(usize::try_from(resolved)
                .ok()
                .filter(|r| *r < list.len())
                .map(|r| list.swap_remove(r))
                .unwrap_or(FeelVal::Null));
        }
    }
    // A boolean filter, evaluated per element.
    let mut out = Vec::new();
    for item in list {
        // The filter frame copies the item as `item`; a context item also has
        // its entries copied into the frame, which is a second copy to charge.
        ctx.budget.charge_copy(&item)?;
        let mut frame = BTreeMap::new();
        if let FeelVal::Context(entries) = &item {
            ctx.budget.charge_copy(&item)?;
            for (k, v) in entries {
                frame.insert(k.clone(), v.clone());
            }
        }
        frame.insert("item".to_string(), item.clone());
        ctx.push(frame);
        let keep = eval_node(idx, ctx);
        ctx.pop();
        if keep? == FeelVal::Bool(true) {
            out.push(item);
        }
    }
    Ok(FeelVal::List(out))
}

fn eval_call(callee: &Node, args: &CallArgs, ctx: &mut Ctx) -> Result<FeelVal, FeelError> {
    // Resolve the callee to a function value, recognising bare builtin names that
    // are not shadowed by a variable.
    let func = match callee {
        Node::Var(name) if !ctx.is_bound(name) && builtins::is_builtin(name) => {
            FeelVal::Function(Func::Builtin(builtins::canonical(name)))
        }
        _ => eval_node(callee, ctx)?,
    };
    let FeelVal::Function(func) = func else {
        return Err(FeelError(format!(
            "cannot call a {} value",
            func.type_name()
        )));
    };

    let positional = match (&func, args) {
        (Func::Builtin(name), CallArgs::Named(named)) => {
            let params = builtins::params(name).ok_or_else(|| {
                FeelError(format!("function '{name}' does not accept named arguments"))
            })?;
            let mut slots: Vec<FeelVal> = vec![FeelVal::Null; params.len()];
            for (k, node) in named {
                let pos = params.iter().position(|p| *p == k).ok_or_else(|| {
                    FeelError(format!("unknown parameter '{k}' for function '{name}'"))
                })?;
                let v = eval_node(node, ctx)?;
                if let Some(slot) = slots.get_mut(pos) {
                    *slot = v;
                }
            }
            slots
        }
        (Func::Lambda { params, .. }, CallArgs::Named(named)) => {
            let mut slots: Vec<FeelVal> = vec![FeelVal::Null; params.len()];
            for (k, node) in named {
                let pos = params
                    .iter()
                    .position(|p| p == k)
                    .ok_or_else(|| FeelError(format!("unknown parameter '{k}'")))?;
                let v = eval_node(node, ctx)?;
                if let Some(slot) = slots.get_mut(pos) {
                    *slot = v;
                }
            }
            slots
        }
        (_, CallArgs::Positional(items)) => items
            .iter()
            .map(|n| eval_node(n, ctx))
            .collect::<Result<Vec<_>, _>>()?,
    };

    apply(&func, positional, ctx)
}

/// Invokes a function value with already-evaluated positional arguments.
pub fn apply(func: &Func, args: Vec<FeelVal>, ctx: &mut Ctx) -> Result<FeelVal, FeelError> {
    match func {
        Func::Builtin(name) => {
            let v = builtins::call(name, args, ctx)?;
            ctx.budget.charge_value(&v)?;
            Ok(v)
        }
        Func::Lambda {
            params,
            body,
            closure,
        } => {
            // Invocation deep-copies the captured frame: charge it (#2301).
            ctx.budget.charge_frame(closure)?;
            ctx.budget.charge(param_bytes(params))?;
            let mut body_ctx = Ctx::new(ctx.base);
            // The budget follows the call so recursion cannot reset it.
            body_ctx.budget = std::mem::take(&mut ctx.budget);
            body_ctx.push((**closure).clone());
            // Arguments are MOVED into the frame, never deep-copied again:
            // the caller already owns (and has charged) them (#2390).
            let mut frame = BTreeMap::new();
            let mut rest = args.into_iter();
            for p in params.iter() {
                frame.insert(p.clone(), rest.next().unwrap_or(FeelVal::Null));
            }
            body_ctx.push(frame);
            let result = eval_node(body, &mut body_ctx);
            ctx.budget = std::mem::take(&mut body_ctx.budget);
            result
        }
    }
}

// --- Member access ----------------------------------------------------------

/// Member access. It consumes the base so a context entry is *moved* out,
/// never deep-copied, and charges everything it newly allocates — a projected
/// list's slots and each secret-reference string — so member access cannot
/// grow memory past the evaluation budget (#2301).
fn member(v: FeelVal, name: &str, budget: &mut Budget) -> Result<FeelVal, FeelError> {
    Ok(match v {
        FeelVal::Context(mut entries) => entries.remove(name).unwrap_or(FeelVal::Null),
        // #1296: `camunda.secrets.<name>` — the sentinel builtin marker the
        // `camunda` variable's `secrets` member carries — evaluates to its own
        // reference text (never resolved here; see the `Node::Var` arm). This
        // arm fires both for a direct access and for each element of a list
        // projection (`[camunda.secrets].NAME`).
        FeelVal::Function(Func::Builtin("camunda.secrets")) => {
            let text = format!("camunda.secrets.{name}");
            budget.charge(text.len())?;
            FeelVal::Str(text)
        }
        // Projection: `list.field` maps the access over each element.
        FeelVal::List(items) => {
            budget.charge(items.len())?;
            let mut out = Vec::with_capacity(items.len());
            for i in items {
                out.push(member(i, name, budget)?);
            }
            FeelVal::List(out)
        }
        FeelVal::Date(d) => date_member(&d, name),
        FeelVal::DateTime(dt) => datetime_member(&dt, name),
        FeelVal::Time(t) => time_member(&t, name),
        FeelVal::YmDur(d) => ym_member(&d, name),
        FeelVal::DtDur(d) => dt_member(&d, name),
        _ => FeelVal::Null,
    })
}

fn date_member(d: &Date, name: &str) -> FeelVal {
    match name {
        "year" => FeelVal::Int(d.year as i64),
        "month" => FeelVal::Int(d.month as i64),
        "day" => FeelVal::Int(d.day as i64),
        "weekday" => FeelVal::Int(d.weekday() as i64),
        _ => FeelVal::Null,
    }
}

fn time_member(t: &Time, name: &str) -> FeelVal {
    match name {
        "hour" => FeelVal::Int(t.hour as i64),
        "minute" => FeelVal::Int(t.minute as i64),
        "second" => FeelVal::Int(t.second as i64),
        "timezone" => t.zone.clone().map(FeelVal::Str).unwrap_or(FeelVal::Null),
        _ => FeelVal::Null,
    }
}

fn datetime_member(dt: &DateTime, name: &str) -> FeelVal {
    match name {
        "year" | "month" | "day" | "weekday" => date_member(&dt.date, name),
        "hour" | "minute" | "second" | "timezone" => time_member(&dt.time, name),
        _ => FeelVal::Null,
    }
}

fn ym_member(d: &YmDuration, name: &str) -> FeelVal {
    match name {
        "years" => FeelVal::Int(d.months / 12),
        "months" => FeelVal::Int(d.months % 12),
        _ => FeelVal::Null,
    }
}

fn dt_member(d: &DtDuration, name: &str) -> FeelVal {
    const NS: i128 = 1_000_000_000;
    let secs = d.nanos / NS;
    match name {
        "days" => FeelVal::Int((secs / 86_400) as i64),
        "hours" => FeelVal::Int(((secs / 3_600) % 24) as i64),
        "minutes" => FeelVal::Int(((secs / 60) % 60) as i64),
        "seconds" => FeelVal::Int((secs % 60) as i64),
        _ => FeelVal::Null,
    }
}

// --- in / instance of -------------------------------------------------------

/// `x in rhs`. A list tests membership (mismatched items simply do not match);
/// a range or a single value against an ill-typed `x` is a suppressed failure
/// (`null`), as in feel-scala (#1392); a `null` on either side of a single-value
/// test is a plain `false`.
fn in_test(x: &FeelVal, rhs: &FeelVal, budget: &mut Budget) -> Result<FeelVal, FeelError> {
    Ok(match rhs {
        FeelVal::Range(r) => range_contains(r, x).map_or(FeelVal::Null, FeelVal::Bool),
        FeelVal::List(items) => {
            let mut found = false;
            for item in items {
                let hit = match item {
                    FeelVal::Range(r) => {
                        budget.work(1)?;
                        range_contains(r, x) == Some(true)
                    }
                    other => feel_eq(x, other, budget)?,
                };
                if hit {
                    found = true;
                    break;
                }
            }
            FeelVal::Bool(found)
        }
        other if matches!(x, FeelVal::Null) || matches!(other, FeelVal::Null) => {
            FeelVal::Bool(feel_eq(x, other, budget)?)
        }
        other => eq_op(x, other, budget)?,
    })
}

/// Range membership; `None` when `x` is incomparable with a bound.
fn range_contains(r: &Range, x: &FeelVal) -> Option<bool> {
    let lower_ok = match &r.start {
        None => true,
        Some(s) => match compare(x, s)? {
            Ordering::Greater => true,
            Ordering::Equal => r.start_inclusive,
            Ordering::Less => false,
        },
    };
    let upper_ok = match &r.end {
        None => true,
        Some(e) => match compare(x, e)? {
            Ordering::Less => true,
            Ordering::Equal => r.end_inclusive,
            Ordering::Greater => false,
        },
    };
    Some(lower_ok && upper_ok)
}

fn instance_of(v: &FeelVal, ty: &str) -> bool {
    match ty {
        "number" => v.is_number(),
        "string" => matches!(v, FeelVal::Str(_)),
        "boolean" => matches!(v, FeelVal::Bool(_)),
        "list" => matches!(v, FeelVal::List(_)),
        "context" => matches!(v, FeelVal::Context(_)),
        "date" => matches!(v, FeelVal::Date(_)),
        "time" => matches!(v, FeelVal::Time(_)),
        "date and time" => matches!(v, FeelVal::DateTime(_)),
        "years and months duration" => matches!(v, FeelVal::YmDur(_)),
        "days and time duration" => matches!(v, FeelVal::DtDur(_)),
        "duration" => matches!(v, FeelVal::YmDur(_) | FeelVal::DtDur(_)),
        "function" => matches!(v, FeelVal::Function(_)),
        "null" => matches!(v, FeelVal::Null),
        "any" => true,
        _ => false,
    }
}

// --- Binary operators -------------------------------------------------------

fn eval_binary(op: BinOp, lhs: &Node, rhs: &Node, ctx: &mut Ctx) -> Result<FeelVal, FeelError> {
    // `and`/`or` use three-valued logic and short-circuit where possible.
    match op {
        BinOp::And => {
            let l = eval_node(lhs, ctx)?;
            if l == FeelVal::Bool(false) {
                return Ok(FeelVal::Bool(false));
            }
            let r = eval_node(rhs, ctx)?;
            return Ok(ternary_and(&l, &r));
        }
        BinOp::Or => {
            let l = eval_node(lhs, ctx)?;
            if l == FeelVal::Bool(true) {
                return Ok(FeelVal::Bool(true));
            }
            let r = eval_node(rhs, ctx)?;
            return Ok(ternary_or(&l, &r));
        }
        _ => {}
    }

    let l = eval_node(lhs, ctx)?;
    let r = eval_node(rhs, ctx)?;
    // An operator applied to ill-typed operands is a *suppressed failure* in
    // feel-scala (the FEEL engine Zeebe embeds): the result is `null`, never an
    // evaluation error (#1392). Each operator therefore yields `Option`, and
    // `None` (the type error) is mapped to `null` in this single place.
    let out = match op {
        BinOp::Add => add(&l, &r),
        BinOp::Sub => sub(&l, &r),
        BinOp::Mul => mul(&l, &r),
        BinOp::Div => div(&l, &r),
        BinOp::Exp => match (l.as_f64(), r.as_f64()) {
            (Some(a), Some(b)) => Some(FeelVal::num(libm::pow(a, b))),
            _ => None,
        },
        BinOp::Eq => Some(eq_op(&l, &r, &mut ctx.budget)?),
        BinOp::Ne => Some(match eq_op(&l, &r, &mut ctx.budget)? {
            FeelVal::Bool(b) => FeelVal::Bool(!b),
            other => other,
        }),
        BinOp::Lt => cmp_op(&l, &r, |o| o.is_lt()),
        BinOp::Le => cmp_op(&l, &r, |o| o.is_le()),
        BinOp::Gt => cmp_op(&l, &r, |o| o.is_gt()),
        BinOp::Ge => cmp_op(&l, &r, |o| o.is_ge()),
        // Handled (short-circuiting) above.
        BinOp::And | BinOp::Or => None,
    };
    let out = out.unwrap_or(FeelVal::Null);
    if op == BinOp::Add {
        // String concatenation can double a value per step; charge it.
        ctx.budget.charge_value(&out)?;
    }
    Ok(out)
}

const NANOS_PER_SEC: i128 = 1_000_000_000;

fn add(l: &FeelVal, r: &FeelVal) -> Option<FeelVal> {
    use FeelVal::*;
    if let (Some(a), Some(b)) = (l.as_f64(), r.as_f64()) {
        return Some(FeelVal::num(a + b));
    }
    match (l, r) {
        (Str(a), Str(b)) => Some(Str(format!("{a}{b}"))),
        // date/datetime + durations (commutative)
        (Date(d), YmDur(y)) | (YmDur(y), Date(d)) => Some(FeelVal::Date(d.add_months(y.months))),
        (Date(d), DtDur(dt)) | (DtDur(dt), Date(d)) => {
            let base = super::temporal::DateTime {
                date: *d,
                time: super::temporal::Time::new(0, 0, 0, 0),
            };
            Some(FeelVal::Date(base.add_dt(*dt).date))
        }
        (DateTime(d), YmDur(y)) | (YmDur(y), DateTime(d)) => {
            Some(FeelVal::DateTime(super::temporal::DateTime {
                date: d.date.add_months(y.months),
                time: d.time.clone(),
            }))
        }
        (DateTime(d), DtDur(dt)) | (DtDur(dt), DateTime(d)) => {
            Some(FeelVal::DateTime(d.add_dt(*dt)))
        }
        (Time(t), DtDur(dt)) | (DtDur(dt), Time(t)) => {
            let nanos = t.nano_of_day().checked_add(dt.nanos)?;
            Some(FeelVal::Time(time_from_nanos(nanos, t)))
        }
        (YmDur(a), YmDur(b)) => Some(FeelVal::YmDur(YmDuration::new(
            a.months.checked_add(b.months)?,
        ))),
        (DtDur(a), DtDur(b)) => Some(FeelVal::DtDur(DtDuration::from_nanos(
            a.nanos.checked_add(b.nanos)?,
        ))),
        _ => None,
    }
}

fn sub(l: &FeelVal, r: &FeelVal) -> Option<FeelVal> {
    use FeelVal::*;
    if let (Some(a), Some(b)) = (l.as_f64(), r.as_f64()) {
        return Some(FeelVal::num(a - b));
    }
    // Every integer operation below is checked: overflow is `null` (#2301).
    match (l, r) {
        (Date(a), Date(b)) => Some(FeelVal::DtDur(DtDuration::from_seconds(
            a.epoch_day()
                .checked_sub(b.epoch_day())?
                .checked_mul(86_400)?,
        ))),
        (DateTime(a), DateTime(b)) => Some(FeelVal::DtDur(DtDuration::from_nanos(
            a.epoch_nanos().checked_sub(b.epoch_nanos())?,
        ))),
        (Time(a), Time(b)) => Some(FeelVal::DtDur(DtDuration::from_nanos(
            a.nano_of_day().checked_sub(b.nano_of_day())?,
        ))),
        (Date(d), YmDur(y)) => Some(FeelVal::Date(d.add_months(y.months.checked_neg()?))),
        (Date(d), DtDur(dt)) => {
            let base = super::temporal::DateTime {
                date: *d,
                time: super::temporal::Time::new(0, 0, 0, 0),
            };
            Some(FeelVal::Date(
                base.add_dt(DtDuration::from_nanos(dt.nanos.checked_neg()?))
                    .date,
            ))
        }
        (DateTime(d), YmDur(y)) => Some(FeelVal::DateTime(super::temporal::DateTime {
            date: d.date.add_months(y.months.checked_neg()?),
            time: d.time.clone(),
        })),
        (DateTime(d), DtDur(dt)) => Some(FeelVal::DateTime(
            d.add_dt(DtDuration::from_nanos(dt.nanos.checked_neg()?)),
        )),
        (Time(t), DtDur(dt)) => Some(FeelVal::Time(time_from_nanos(
            t.nano_of_day().checked_sub(dt.nanos)?,
            t,
        ))),
        (YmDur(a), YmDur(b)) => Some(FeelVal::YmDur(YmDuration::new(
            a.months.checked_sub(b.months)?,
        ))),
        (DtDur(a), DtDur(b)) => Some(FeelVal::DtDur(DtDuration::from_nanos(
            a.nanos.checked_sub(b.nanos)?,
        ))),
        _ => None,
    }
}

fn mul(l: &FeelVal, r: &FeelVal) -> Option<FeelVal> {
    use FeelVal::*;
    if let (Some(a), Some(b)) = (l.as_f64(), r.as_f64()) {
        return Some(FeelVal::num(a * b));
    }
    match (l, r) {
        (YmDur(d), other) | (other, YmDur(d)) => other
            .as_f64()
            .map(|n| FeelVal::YmDur(YmDuration::new((d.months as f64 * n).round() as i64))),
        (DtDur(d), other) | (other, DtDur(d)) => other
            .as_f64()
            .map(|n| FeelVal::DtDur(DtDuration::from_nanos((d.nanos as f64 * n).round() as i128))),
        _ => None,
    }
}

fn div(l: &FeelVal, r: &FeelVal) -> Option<FeelVal> {
    use FeelVal::*;
    if let (Some(a), Some(b)) = (l.as_f64(), r.as_f64()) {
        return if b == 0.0 {
            Some(FeelVal::Null)
        } else {
            Some(FeelVal::num(a / b))
        };
    }
    match (l, r) {
        (YmDur(a), YmDur(b)) => {
            if b.months == 0 {
                Some(FeelVal::Null)
            } else {
                Some(FeelVal::num(a.months as f64 / b.months as f64))
            }
        }
        (DtDur(a), DtDur(b)) => {
            if b.nanos == 0 {
                Some(FeelVal::Null)
            } else {
                Some(FeelVal::num(a.nanos as f64 / b.nanos as f64))
            }
        }
        (YmDur(d), other) => match other.as_f64() {
            Some(x) if x != 0.0 => Some(FeelVal::YmDur(YmDuration::new(
                (d.months as f64 / x).round() as i64,
            ))),
            Some(_) => Some(FeelVal::Null),
            None => None,
        },
        (DtDur(d), other) => match other.as_f64() {
            Some(x) if x != 0.0 => Some(FeelVal::DtDur(DtDuration::from_nanos(
                (d.nanos as f64 / x).round() as i128,
            ))),
            Some(_) => Some(FeelVal::Null),
            None => None,
        },
        _ => None,
    }
}

fn time_from_nanos(nanos: i128, like: &Time) -> Time {
    let day = 86_400 * NANOS_PER_SEC;
    let n = nanos.rem_euclid(day);
    let nano = (n % NANOS_PER_SEC) as u32;
    let secs = n / NANOS_PER_SEC;
    Time {
        hour: ((secs / 3600) % 24) as u32,
        minute: ((secs / 60) % 60) as u32,
        second: (secs % 60) as u32,
        nano,
        offset_seconds: like.offset_seconds,
        zone: like.zone.clone(),
    }
}

// --- Equality & comparison --------------------------------------------------

/// Structural FEEL equality, charging one step per visited value node to the
/// shared evaluation budget (#2301). A single comparison is bounded by the
/// operands' size (itself bounded by the element budget); charging it keeps
/// *repeated* deep comparisons (in a `for`, a membership scan, `=` over nested
/// values) inside the step budget. There is deliberately no uncharged
/// variant, so no equality site can bypass the budget.
pub fn feel_eq(l: &FeelVal, r: &FeelVal, budget: &mut Budget) -> Result<bool, FeelError> {
    let mut visited: u64 = 0;
    let eq = eq_counted(l, r, &mut visited);
    budget.work(usize::try_from(visited).unwrap_or(usize::MAX))?;
    Ok(eq)
}

fn eq_counted(l: &FeelVal, r: &FeelVal, visited: &mut u64) -> bool {
    use FeelVal::*;
    *visited = visited.saturating_add(1);
    match (l, r) {
        (a, b) if a.is_number() && b.is_number() => a.as_f64() == b.as_f64(),
        (List(a), List(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| eq_counted(x, y, visited))
        }
        (Context(a), Context(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).map(|w| eq_counted(v, w, visited)).unwrap_or(false))
        }
        (Date(_), Date(_))
        | (Time(_), Time(_))
        | (DateTime(_), DateTime(_))
        | (YmDur(_), YmDur(_))
        | (DtDur(_), DtDur(_)) => compare(l, r) == Some(Ordering::Equal),
        // Functions compare by identity, never by a deep walk of the lambda's
        // AST and captured closure, which the step budget would not see (#2301).
        (Function(a), Function(b)) => func_identity_eq(a, b),
        // Range bounds are arbitrary values: walk them through the charged
        // equality, never the derived `==` (#2301).
        (Range(a), Range(b)) => {
            a.start_inclusive == b.start_inclusive
                && a.end_inclusive == b.end_inclusive
                && opt_eq_counted(&a.start, &b.start, visited)
                && opt_eq_counted(&a.end, &b.end, visited)
        }
        // Only scalars reach the derived `==` here: every compound variant
        // (List, Context, Range, Function) has an arm above.
        _ => l == r,
    }
}

fn opt_eq_counted(a: &Option<FeelVal>, b: &Option<FeelVal>, visited: &mut u64) -> bool {
    match (a, b) {
        (Some(x), Some(y)) => eq_counted(x, y, visited),
        (None, None) => true,
        _ => false,
    }
}

/// Identity equality for function values: the same builtin, or the same
/// lambda instance (shared body and closure). O(1) apart from the parameter
/// names, so it needs no budget charge.
fn func_identity_eq(a: &Func, b: &Func) -> bool {
    match (a, b) {
        (Func::Builtin(x), Func::Builtin(y)) => x == y,
        (
            Func::Lambda {
                params: pa,
                body: ba,
                closure: ca,
            },
            Func::Lambda {
                params: pb,
                body: bb,
                closure: cb,
            },
        ) => Rc::ptr_eq(ba, bb) && Rc::ptr_eq(ca, cb) && pa == pb,
        _ => false,
    }
}

pub fn compare(l: &FeelVal, r: &FeelVal) -> Option<Ordering> {
    use FeelVal::*;
    if let (Some(a), Some(b)) = (l.as_f64(), r.as_f64()) {
        return a.partial_cmp(&b);
    }
    match (l, r) {
        (Str(a), Str(b)) => Some(a.cmp(b)),
        (Date(a), Date(b)) => Some(a.cmp(b)),
        (Time(a), Time(b)) => Some(a.cmp(b)),
        (DateTime(a), DateTime(b)) => Some(a.cmp(b)),
        (YmDur(a), YmDur(b)) => Some(a.cmp(b)),
        (DtDur(a), DtDur(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn cmp_op(l: &FeelVal, r: &FeelVal, f: impl Fn(Ordering) -> bool) -> Option<FeelVal> {
    compare(l, r).map(|o| FeelVal::Bool(f(o)))
}

/// The `=` operator. `null` against anything is a plain boolean; two non-null
/// values of different types are a suppressed failure (`null`), as in
/// feel-scala (#1394). Nested list / context items keep [`feel_eq`]'s
/// structural `false` on a mismatch, which feel-scala also does.
fn eq_op(l: &FeelVal, r: &FeelVal, budget: &mut Budget) -> Result<FeelVal, FeelError> {
    let either_null = matches!(l, FeelVal::Null) || matches!(r, FeelVal::Null);
    Ok(if either_null || l.type_name() == r.type_name() {
        FeelVal::Bool(feel_eq(l, r, budget)?)
    } else {
        FeelVal::Null
    })
}

fn ternary_and(l: &FeelVal, r: &FeelVal) -> FeelVal {
    match (l.as_bool(), r.as_bool()) {
        (Some(false), _) | (_, Some(false)) => FeelVal::Bool(false),
        (Some(true), Some(true)) => FeelVal::Bool(true),
        _ => FeelVal::Null,
    }
}

fn ternary_or(l: &FeelVal, r: &FeelVal) -> FeelVal {
    match (l.as_bool(), r.as_bool()) {
        (Some(true), _) | (_, Some(true)) => FeelVal::Bool(true),
        (Some(false), Some(false)) => FeelVal::Bool(false),
        _ => FeelVal::Null,
    }
}
