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
