//! Equivalence of the equal-write kernel with the inline rules it replaced
//! (#2906), exhaustive over every input.
use super::*;

const B: [bool; 2] = [false, true];

#[test]
fn scope_captures_matches_legacy_walk_rule() {
    for holds in B {
        for equal in B {
            for suppress in B {
                // Legacy `propagate_variables`: `holds && !unchanged`, where
                // `unchanged = suppress && equal`.
                let legacy = holds && !(suppress && equal);
                assert_eq!(scope_captures(holds, equal, suppress), legacy);
            }
        }
    }
}

/// #2906 review: an equal value held by a task-local input mapping (no path
/// seed) is dropped when the tool's output mappings capture the result, like
/// job completion's equal-write suppression — never an unchanged record.
#[test]
fn equal_input_mapped_value_is_dropped_without_a_path_seed() {
    assert_eq!(
        script_result_route(true, false, true, true),
        ScriptResultRoute::Drop
    );
    assert_eq!(
        script_result_route(true, false, true, false),
        ScriptResultRoute::WriteLocal
    );
    assert_eq!(
        script_result_route(false, false, true, true),
        ScriptResultRoute::Propagate
    );
}

#[test]
fn script_result_route_matches_legacy_adhoc_rule() {
    for has_outputs in B {
        for declared in B {
            for equal in B {
                for suppress in B {
                    let captured = has_outputs || (declared && (!equal || !suppress));
                    let legacy = if !captured {
                        ScriptResultRoute::Propagate
                    } else if !(equal && suppress) {
                        ScriptResultRoute::WriteLocal
                    } else {
                        ScriptResultRoute::Drop
                    };
                    assert_eq!(
                        script_result_route(has_outputs, declared, equal, suppress),
                        legacy
                    );
                }
            }
        }
    }
}

/// Operator review of #2911: an unchanged input-mapped value is not consumed
/// by the task scope; the distinct inner seed captures it.
#[test]
fn seeded_result_scope_walks_task_then_inner() {
    use SeededResultScope::*;
    assert_eq!(seeded_result_scope(true, true, false, true), Inner);
    assert_eq!(seeded_result_scope(true, true, true, true), Propagate);
    assert_eq!(seeded_result_scope(true, false, false, true), Task);
    assert_eq!(seeded_result_scope(true, true, false, false), Task);
    assert_eq!(seeded_result_scope(false, false, false, true), Inner);
    assert_eq!(seeded_result_scope(false, false, true, true), Propagate);
}

#[test]
fn handoff_has_outputs_matches_legacy_rule_over_every_input() {
    for explicit in B {
        for bridged in B {
            for propagate in B {
                // Inline rule of `Engine::complete_adhoc_tool` (#2981).
                let legacy = explicit || (bridged && !propagate);
                assert_eq!(handoff_has_outputs(explicit, bridged, propagate), legacy);
            }
        }
    }
    // The #2981 cases: an unmapped bridged tool reads the tool scope when it
    // propagates, and carries the (empty) projection when it does not.
    assert!(!handoff_has_outputs(false, true, true));
    assert!(handoff_has_outputs(false, true, false));
    assert!(!handoff_has_outputs(false, false, true));
}
