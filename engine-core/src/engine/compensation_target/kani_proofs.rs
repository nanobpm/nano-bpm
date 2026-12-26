//! Kani harness for the compensation-target kernel (#2709). Run with
//! `formal/kani/check.sh compensation_target_total_and_exact`.

use super::{select_targets, Selection};

#[kani::proof]
#[kani::unwind(4)]
fn compensation_target_total_and_exact() {
    let targeted: bool = kani::any();
    let matches: [bool; 2] = kani::any();
    let inst_len: usize = kani::any();
    kani::assume(inst_len <= 2);
    let inst_all: [bool; 2] = kani::any();
    let inst = &inst_all[..inst_len];
    let got = select_targets(targeted, &matches, inst);
    assert_eq!(got.len(), 2);
    let mut i = 0;
    while i < 2 {
        let expected = if !targeted {
            Selection::Trigger
        } else if !matches[i] {
            Selection::Skip
        } else if i < inst_len && inst_all[i] {
            Selection::ExpandInstances
        } else {
            Selection::Trigger
        };
        assert!(got[i] == expected);
        i += 1;
    }
    kani::cover!(targeted && got[0] == Selection::ExpandInstances && got[1] == Selection::Skip);
    kani::cover!(targeted && got[0] == Selection::Trigger);
}
