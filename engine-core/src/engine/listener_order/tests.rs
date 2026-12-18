use super::{order_chain, Slot};

/// The reference order: a stable sort of each group by priority descending,
/// built with std's (stable) `sort_by`, independent of the kernel's loop.
fn reference(model_len: usize, priorities: &[i32], after: &[bool]) -> Vec<Slot> {
    let mut before: Vec<usize> = (0..priorities.len()).filter(|&i| !after[i]).collect();
    let mut late: Vec<usize> = (0..priorities.len()).filter(|&i| after[i]).collect();
    before.sort_by(|a, b| priorities[*b].cmp(&priorities[*a]));
    late.sort_by(|a, b| priorities[*b].cmp(&priorities[*a]));
    let mut out: Vec<Slot> = before.into_iter().map(Slot::Global).collect();
    out.extend((0..model_len).map(Slot::Model));
    out.extend(late.into_iter().map(Slot::Global));
    out
}

#[test]
fn zeebe_order_before_model_after_by_priority() {
    // ids in order: a(p1,before) b(p5,after) c(p5,before) d(p1,after) e(p5,before)
    let got = order_chain(2, &[1, 5, 5, 1, 5], &[false, true, false, true, false]);
    assert_eq!(
        got,
        vec![
            Slot::Global(2),
            Slot::Global(4),
            Slot::Global(0),
            Slot::Model(0),
            Slot::Model(1),
            Slot::Global(1),
            Slot::Global(3),
        ]
    );
}

#[test]
fn no_globals_is_the_model_chain() {
    assert_eq!(
        order_chain(3, &[], &[]),
        vec![Slot::Model(0), Slot::Model(1), Slot::Model(2)]
    );
}

#[test]
fn mismatched_lengths_use_the_common_prefix() {
    assert_eq!(order_chain(0, &[1, 2], &[false]), vec![Slot::Global(0)]);
}

/// Exhaustive equivalence with the reference up to 6 globals (three merge
/// passes, odd and even run splits), priorities in
/// {-1, 0, 1} and up to 2 model listeners.
#[test]
fn kernel_matches_reference_exhaustively() {
    let vals = [-1i32, 0, 1];
    for n in 0..=6usize {
        let combos = 3usize.pow(n as u32) * (1usize << n);
        for c in 0..combos {
            let mut rest = c;
            let mut prios = Vec::new();
            let mut after = Vec::new();
            for _ in 0..n {
                prios.push(vals[rest % 3]);
                rest /= 3;
                after.push(rest % 2 == 1);
                rest /= 2;
            }
            for model_len in 0..=2 {
                assert_eq!(
                    order_chain(model_len, &prios, &after),
                    reference(model_len, &prios, &after),
                    "prios={prios:?} after={after:?} model={model_len}"
                );
            }
        }
    }
}

/// #3363 review: a large registry with priorities rising in id order (the
/// insertion sort's quadratic worst case) orders like the reference.
#[test]
fn large_registry_matches_reference() {
    let n = 2_000usize;
    let prios: Vec<i32> = (0..n).map(|i| (i / 3) as i32).collect();
    let after: Vec<bool> = (0..n).map(|i| i % 7 == 0).collect();
    assert_eq!(order_chain(2, &prios, &after), reference(2, &prios, &after));
}
