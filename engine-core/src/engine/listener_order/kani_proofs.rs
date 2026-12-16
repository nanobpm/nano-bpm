//! Kani harness for the listener-chain order kernel (#3277). Run with
//! `formal/kani/check.sh listener_chain_order_is_a_grouped_permutation`.

use super::{order_chain, Slot};

/// For any 3 globals (symbolic priority and group) and up to 2 model
/// listeners, `order_chain` is total and returns a permutation of every
/// global and model slot in which: the `before` globals precede every model
/// listener, model listeners keep declaration order, `after` globals follow
/// them, and within each group priorities are non-increasing.
#[kani::proof]
#[kani::unwind(8)]
fn listener_chain_order_is_a_grouped_permutation() {
    let priorities: [i32; 3] = [kani::any(), kani::any(), kani::any()];
    let after: [bool; 3] = [kani::any(), kani::any(), kani::any()];
    let model_len: usize = kani::any();
    kani::assume(model_len <= 2);
    let out = order_chain(model_len, &priorities, &after);
    assert!(out.len() == 3 + model_len);
    let mut seen = [false; 3];
    let mut next_model = 0usize;
    let mut phase = 0u8; // 0 = before globals, 1 = model, 2 = after globals
    let mut last_prio: Option<i32> = None;
    let mut i = 0;
    while i < out.len() {
        match out[i] {
            Slot::Global(k) => {
                assert!(k < 3);
                assert!(!seen[k]);
                seen[k] = true;
                if after[k] {
                    if phase < 2 {
                        phase = 2;
                        last_prio = None;
                    }
                } else {
                    assert!(phase == 0);
                }
                if let Some(p) = last_prio {
                    assert!(priorities[k] <= p);
                }
                last_prio = Some(priorities[k]);
            }
            Slot::Model(m) => {
                assert!(phase <= 1);
                phase = 1;
                assert!(m == next_model);
                next_model += 1;
            }
        }
        i += 1;
    }
    assert!(next_model == model_len);
    kani::cover!(after[0] && !after[1] && priorities[2] > priorities[1] && model_len == 1);
}
