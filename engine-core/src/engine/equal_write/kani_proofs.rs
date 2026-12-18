//! Kani harnesses for the pure equal-write kernel (#2906). See
//! `formal/kani/README.md`.
use super::*;

/// The script route agrees with the canonical per-scope capture rule: it
/// propagates exactly when the tool scope would not capture (and no output
/// mapping owns the result), and drops only an equal, suppressed write the
/// tool scope captures — with or without a path seed (#2906 review).
#[kani::proof]
fn script_result_route_follows_scope_captures() {
    let has_outputs: bool = kani::any();
    let declared: bool = kani::any();
    let equal: bool = kani::any();
    let suppress: bool = kani::any();
    let route = script_result_route(has_outputs, declared, equal, suppress);
    let captured = has_outputs || scope_captures(declared, equal, suppress);
    assert_eq!(route == ScriptResultRoute::Propagate, !captured);
    if route == ScriptResultRoute::Drop {
        assert!(equal && suppress && captured);
    }
    assert!(!scope_captures(false, equal, suppress));
    assert!(scope_captures(true, false, suppress));
    kani::cover!(route == ScriptResultRoute::Propagate);
    kani::cover!(route == ScriptResultRoute::WriteLocal);
    kani::cover!(route == ScriptResultRoute::Drop);
}

/// The seeded completion walk (#2911 review) is the canonical capture rule
/// applied to the task scope, then the inner instance (which holds the name).
#[kani::proof]
fn seeded_result_scope_follows_scope_captures() {
    let task_holds: bool = kani::any();
    let task_equal: bool = kani::any();
    let inner_equal: bool = kani::any();
    let suppress: bool = kani::any();
    let scope = seeded_result_scope(task_holds, task_equal, inner_equal, suppress);
    let task = scope_captures(task_holds, task_equal, suppress);
    assert_eq!(scope == SeededResultScope::Task, task);
    assert_eq!(
        scope == SeededResultScope::Inner,
        !task && scope_captures(true, inner_equal, suppress)
    );
    kani::cover!(scope == SeededResultScope::Task);
    kani::cover!(scope == SeededResultScope::Inner);
    kani::cover!(scope == SeededResultScope::Propagate);
}

/// The hand-off routing (#2981): explicit output mappings always own the
/// result; otherwise only a non-propagating call-activity bridge does, and
/// an unbridged unmapped tool never does.
#[kani::proof]
fn handoff_has_outputs_is_exact() {
    let explicit: bool = kani::any();
    let bridged: bool = kani::any();
    let propagate: bool = kani::any();
    let owns = handoff_has_outputs(explicit, bridged, propagate);
    if explicit {
        assert!(owns);
    }
    if !bridged {
        assert_eq!(owns, explicit);
    }
    if !explicit && bridged {
        assert_eq!(owns, !propagate);
    }
    kani::cover!(!explicit && bridged && propagate && !owns);
    kani::cover!(!explicit && bridged && !propagate && owns);
    kani::cover!(explicit && owns);
}
