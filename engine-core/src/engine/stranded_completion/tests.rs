//! Exhaustive tests for the stranded-completion kernel (#2087).

use super::{decide, Facts, Lifecycle, Repair};

fn all_facts() -> Vec<Facts> {
    let mut out = Vec::new();
    for lifecycle in [Lifecycle::Active, Lifecycle::Completed, Lifecycle::Other] {
        for tokens in 0..3 {
            for plain_end_tokens in 0..=tokens {
                for owns_work in [false, true] {
                    for parent_call_parked in [false, true] {
                        for live_children_on_call in 0..2 {
                            out.push(Facts {
                                lifecycle,
                                tokens,
                                plain_end_tokens,
                                owns_work,
                                parent_call_parked,
                                live_children_on_call,
                            });
                        }
                    }
                }
            }
        }
    }
    out
}

#[test]
fn repairs_exactly_the_stranded_shapes() {
    for f in all_facts() {
        let expected = match f.lifecycle {
            Lifecycle::Active if f.tokens > 0 && f.plain_end_tokens == f.tokens && !f.owns_work => {
                Repair::CompleteEndEvents
            }
            Lifecycle::Completed if f.parent_call_parked && f.live_children_on_call == 0 => {
                Repair::ReleaseParent
            }
            _ => Repair::None,
        };
        assert_eq!(decide(f), expected, "{f:?}");
    }
}

#[test]
fn a_token_still_working_is_never_completed() {
    for f in all_facts() {
        if f.plain_end_tokens < f.tokens || f.owns_work {
            assert_ne!(decide(f), Repair::CompleteEndEvents, "{f:?}");
        }
    }
}

#[test]
fn a_parent_with_a_live_child_is_never_released() {
    for f in all_facts() {
        if f.live_children_on_call > 0 {
            assert_ne!(decide(f), Repair::ReleaseParent, "{f:?}");
        }
    }
}
