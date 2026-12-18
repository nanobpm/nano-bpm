//! Kani harness for the listener-chain order kernel (#3277). Run with
//! `formal/kani/check.sh listener_chain_order_is_a_grouped_permutation`.

use super::{fill_chain, Slot};

/// For any 3 globals (symbolic group, priority in `0..=1`) and up to 1
/// model listener, `fill_chain` (the allocation-free core of
/// `order_chain`) is total and returns a permutation of every
/// global and model slot in which: the `before` globals precede every model
/// listener, model listeners keep declaration order, `after` globals follow
/// them, and within each group priorities are non-increasing.
#[kani::proof]
// Unwind 5 is the exact bound: the longest loop is the 4-slot check loop
// below (4 iterations); every kernel loop runs at most 3. Unwind 6 plus a
// 3-value priority domain timed out the 420 s box (#3646).
#[kani::unwind(5)]
fn listener_chain_order_is_a_grouped_permutation() {
    let priorities: [i32; 3] = [kani::any(), kani::any(), kani::any()];
    let after: [bool; 3] = [kani::any(), kani::any(), kani::any()];
    // Two priority values give both strict inversions and ties (stability)
    // across a 3-slot, two-pass merge; full-width i32 priorities blew the
    // runner's memory cap (CBMC OOM) and `-1..=1` at unwind 6 timed out (#3646).
    // The exhaustive unit test (`tests.rs`) covers wider domains.
    kani::assume(priorities[0] >= 0 && priorities[0] <= 1);
    kani::assume(priorities[1] >= 0 && priorities[1] <= 1);
    kani::assume(priorities[2] >= 0 && priorities[2] <= 1);
    let model_len: usize = kani::any();
    kani::assume(model_len <= 1);
    let mut buf = [Slot::Model(0); 4];
    let mut scratch = [Slot::Model(0); 3];
    let len = fill_chain(model_len, &priorities, &after, &mut buf, &mut scratch);
    assert!(len == 3 + model_len);
    let out = &buf[..len];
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
