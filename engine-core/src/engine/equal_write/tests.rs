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

#[test]
fn script_result_route_matches_legacy_adhoc_rule() {
    for has_outputs in B {
        for declared in B {
            for equal in B {
                for suppress in B {
                    // `equal` implies `declared` (an undeclared name has no value).
                    if equal && !declared {
                        continue;
                    }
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
