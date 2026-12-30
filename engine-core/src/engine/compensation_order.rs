//! The pure whole-scope compensation trigger-order kernel (#2711).
//!
//! A compensation throw with no `activityRef` compensates the WHOLE scope it
//! runs in. Zeebe (`BpmnCompensationSubscriptionBehaviour.
//! triggerCompensationInScope`) reads the instance's subscriptions from a
//! column family keyed by subscription record key, i.e. in creation
//! (completion) order, oldest first. It triggers the throw scope's direct
//! subscriptions in that order and, as each **scope subscription** (a completed
//! flow scope holding nested subscriptions) is reached, descends depth-first
//! into the subscriptions recorded inside it
//! (`triggerCompensationFromTopToBottom`) before moving on. Every handler is
//! activated in the same batch, so the handlers run concurrently. Handlers are
//! NOT run newest-first.
//!
//! The collector (`Engine::plan_compensation_fanout` in `boundary.rs`) reads
//! the instance's subscriptions (creation order), maps each subscription's
//! recorded scope to a dense parent index and calls this kernel, which only
//! decides the order.

/// Decides the trigger order of a whole-scope compensation throw.
///
/// The subscriptions are given in creation order, indexed `0..n` where
/// `n = parent.len()`:
///
/// * `parent[i]` is where subscription `i` was recorded: `n` for the throw's
///   own scope, `j < n` for the scope subscription `j`, and any other value for
///   a scope this throw does not reach;
/// * `is_scope[i]` is true when subscription `i` is a scope subscription,
///   whose nested subscriptions are triggered right after it. A missing entry
///   reads as `false`.
///
/// Returns `(subscription index, parent)` pairs in trigger order: a pre-order,
/// depth-first walk from the throw scope, visiting each scope's subscriptions
/// in creation order. Each subscription is triggered at most once, so the
/// kernel terminates on any input, including a cyclic `parent`.
pub(crate) fn trigger_order(parent: &[usize], is_scope: &[bool]) -> Vec<(usize, usize)> {
    let n = parent.len();
    let buckets = n.saturating_add(1);
    // Dense child buckets (CSR), built once so the walk is linear: `start[s]..
    // start[s + 1]` indexes `children`, which lists scope `s`'s subscriptions
    // in creation order. Parents outside `0..=n` are unreachable and skipped.
    let mut start: Vec<usize> = vec![0; buckets.saturating_add(1)];
    let mut i = 0;
    while i < n {
        if let Some(p) = parent.get(i) {
            if *p <= n {
                if let Some(c) = start.get_mut(p.saturating_add(1)) {
                    *c = c.saturating_add(1);
                }
            }
        }
        i += 1;
    }
    let mut s = 0;
    while s < buckets {
        let prev = start.get(s).copied().unwrap_or(0);
        if let Some(c) = start.get_mut(s.saturating_add(1)) {
            *c = c.saturating_add(prev);
        }
        s += 1;
    }
    let mut fill: Vec<usize> = start.clone();
    let mut children: Vec<usize> = vec![0; n];
    i = 0;
    while i < n {
        if let Some(p) = parent.get(i) {
            if *p <= n {
                if let Some(f) = fill.get_mut(*p) {
                    if let Some(slot) = children.get_mut(*f) {
                        *slot = i;
                    }
                    *f = f.saturating_add(1);
                }
            }
        }
        i += 1;
    }
    // Fixed-size buffers with explicit cursors instead of `Vec::push`/`pop`:
    // at most n triggers and n + 1 frames, so nothing reallocates, and the
    // walk stays small enough for Kani (#2792).
    let mut order: Vec<(usize, usize)> = vec![(0, 0); n];
    let mut count: usize = 0;
    let mut taken: Vec<bool> = vec![false; n];
    // (scope, next position in `children`, end of the scope's bucket). A frame
    // is pushed only for the root and for a newly taken subscription, so there
    // are at most n + 1 frames, and each child is looked at once per frame of
    // its scope: O(n) for an acyclic parent mapping.
    let (lo, hi) = bucket(&start, n);
    let mut stack: Vec<(usize, usize, usize)> = vec![(0, 0, 0); buckets];
    if let Some(root) = stack.get_mut(0) {
        *root = (n, lo, hi);
    }
    let mut depth: usize = 1;
    while depth > 0 {
        let Some(top) = stack.get_mut(depth - 1) else {
            break;
        };
        let scope = top.0;
        let pos = top.1;
        if pos >= top.2 {
            depth -= 1;
            continue;
        }
        top.1 = pos.saturating_add(1);
        let Some(child) = children.get(pos).copied() else {
            continue;
        };
        let already = taken.get(child).copied().unwrap_or(true);
        if already {
            continue;
        }
        if let Some(slot) = taken.get_mut(child) {
            *slot = true;
        }
        if let Some(slot) = order.get_mut(count) {
            *slot = (child, scope);
            count = count.saturating_add(1);
        }
        if is_scope.get(child).copied().unwrap_or(false) {
            let (lo, hi) = bucket(&start, child);
            if let Some(frame) = stack.get_mut(depth) {
                *frame = (child, lo, hi);
                depth = depth.saturating_add(1);
            }
        }
    }
    order.truncate(count);
    order
}

/// The `children` range `start[scope]..start[scope + 1]` of `scope`'s bucket.
fn bucket(start: &[usize], scope: usize) -> (usize, usize) {
    let lo = start.get(scope).copied().unwrap_or(0);
    let hi = start.get(scope.saturating_add(1)).copied().unwrap_or(lo);
    (lo, hi)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// The pre-#2711 traversal of `plan_compensation_fanout`, verbatim in
    /// shape: subscriptions `(scope key, element instance key, is scope
    /// subscription)` in creation order, bucketed by scope key, walked from
    /// `root` with an explicit stack, each nested bucket consumed by the first
    /// scope subscription that reaches it. Returns `(index, parent key)`.
    fn legacy(subs: &[(u64, u64, bool)], root: u64) -> Vec<(usize, u64)> {
        let mut by_scope: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for (i, s) in subs.iter().enumerate() {
            by_scope.entry(s.0).or_default().push(i);
        }
        let mut out = Vec::new();
        let mut stack: Vec<(u64, std::vec::IntoIter<usize>)> =
            vec![(root, by_scope.remove(&root).unwrap_or_default().into_iter())];
        while let Some((current, iter)) = stack.last_mut() {
            let current = *current;
            let Some(i) = iter.next() else {
                stack.pop();
                continue;
            };
            out.push((i, current));
            if subs[i].2 {
                let nested = by_scope.remove(&subs[i].1).unwrap_or_default();
                stack.push((subs[i].1, nested.into_iter()));
            }
        }
        out
    }

    /// The collector mapping `plan_compensation_fanout` performs, over the
    /// same triples.
    fn via_kernel(subs: &[(u64, u64, bool)], root: u64) -> Vec<(usize, u64)> {
        let n = subs.len();
        let parent = super::super::boundary::compensation_parents(
            subs.iter().map(|s| (s.0, s.1, s.2)),
            root,
            None,
        );
        let is_scope: Vec<bool> = subs.iter().map(|s| s.2).collect();
        trigger_order(&parent, &is_scope)
            .into_iter()
            .map(|(i, p)| (i, if p == n { root } else { subs[p].1 }))
            .collect()
    }

    /// Equivalence (AGENTS.md "Write Provable Code"): the kernel plus its
    /// collector mapping reproduce the pre-extraction traversal over EVERY
    /// subscription list of up to 4 entries drawn from 4 scope keys (the throw
    /// scope `0` and three sub-process keys), 3 element instance keys and both
    /// subscription kinds, including self-referential keys. Two scope
    /// subscriptions never share an element instance key (keys are minted
    /// unique and a completed flow scope records one scope subscription), so
    /// such lists are skipped.
    #[test]
    fn kernel_matches_the_legacy_traversal_exhaustively() {
        let mut atoms = Vec::new();
        for scope in 0..4u64 {
            for eik in 1..4u64 {
                for is_scope in [false, true] {
                    atoms.push((scope, eik, is_scope));
                }
            }
        }
        let mut checked = 0usize;
        for len in 0..=4usize {
            let mut idx = vec![0usize; len];
            loop {
                let subs: Vec<_> = idx.iter().map(|i| atoms[*i]).collect();
                let scope_keys: Vec<u64> = subs.iter().filter(|s| s.2).map(|s| s.1).collect();
                let unique = scope_keys
                    .iter()
                    .enumerate()
                    .all(|(i, k)| !scope_keys[..i].contains(k));
                if unique {
                    assert_eq!(via_kernel(&subs, 0), legacy(&subs, 0), "subs = {subs:?}");
                    checked += 1;
                }
                let mut k = 0;
                while k < len {
                    idx[k] += 1;
                    if idx[k] < atoms.len() {
                        break;
                    }
                    idx[k] = 0;
                    k += 1;
                }
                if k == len {
                    break;
                }
            }
        }
        assert!(checked > 100_000);
    }

    /// Review on https://github.com/nanobpm/nano-bpm/pull/2755: a wide fan-out
    /// (many completed sub-processes, each holding one subscription) must be
    /// walked from dense buckets, not by rescanning every subscription per
    /// scope. 20 000 sub-processes = 40 000 subscriptions; a quadratic walk
    /// does ~8e8 parent checks here, the bucketed walk ~4e4.
    #[test]
    fn wide_fanout_is_walked_in_linear_time() {
        let k = 20_000usize;
        let n = 2 * k;
        let mut parent = vec![0usize; n];
        let mut is_scope = vec![false; n];
        for j in 0..k {
            parent[j] = n;
            is_scope[j] = true;
            parent[k + j] = j;
        }
        let order = trigger_order(&parent, &is_scope);
        let mut expected = Vec::with_capacity(n);
        for j in 0..k {
            expected.push((j, n));
            expected.push((k + j, j));
        }
        assert_eq!(order, expected);
    }

    /// The Zeebe shape (#2711): creation order at the top, depth-first into a
    /// scope subscription as soon as it is reached.
    #[test]
    fn creation_order_depth_first() {
        // 0: a task nested in the sub-process (recorded first), 1: the
        // sub-process's scope subscription, 2: a later task in the throw
        // scope, 3: a subscription in a scope the throw does not reach.
        let parent = [1, 4, 4, 7];
        let is_scope = [false, true, false, false];
        assert_eq!(
            trigger_order(&parent, &is_scope),
            vec![(1, 4), (0, 1), (2, 4)]
        );
    }

    #[test]
    fn short_or_cyclic_inputs_are_total() {
        assert_eq!(trigger_order(&[], &[]), vec![]);
        assert_eq!(trigger_order(&[0], &[true]), vec![]);
        assert_eq!(trigger_order(&[2, 0], &[true]), vec![(0, 2), (1, 0)]);
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// The kernel never panics on any input up to 3 subscriptions; every
    /// subscription is triggered at most once, only from the throw scope or
    /// from an already triggered scope subscription that precedes it in the
    /// order; and every subscription recorded directly in the throw scope is
    /// triggered.
    ///
    /// Unwind 8 is complete: the count/fill loops run <= n <= 3 times, the
    /// prefix sum <= n + 1 times, and the walk <= 7 times (<= n + 1 frame
    /// pops plus <= n child visits, each bucket scanned by one frame at most).
    #[kani::proof]
    #[kani::unwind(8)]
    fn compensation_trigger_order_total_and_sound() {
        const N: usize = 3;
        // One concrete length per branch: a symbolic `len` makes every
        // vector in the kernel symbolically sized, and symbolic execution
        // of the walk then ran out of memory (#2792).
        let len: usize = kani::any();
        kani::assume(len <= N);
        let nested = match len {
            0 => check::<0>(),
            1 => check::<1>(),
            2 => check::<2>(),
            _ => check::<3>(),
        };
        // One cover outside the monomorphized `check`: a cover inside it is
        // instantiated once per length, and the L < 3 copies are vacuous.
        kani::cover!(nested);
    }

    /// Returns whether all L = 3 subscriptions fired and the third was
    /// triggered from a nested scope (the non-vacuity witness).
    fn check<const L: usize>() -> bool {
        let mut parent = [0usize; L];
        let mut is_scope = [false; L];
        let mut i = 0;
        while i < L {
            let p: usize = kani::any();
            kani::assume(p <= L + 1);
            parent[i] = p;
            is_scope[i] = kani::any();
            i += 1;
        }
        let order = trigger_order(&parent, &is_scope);
        assert!(order.len() <= L);
        let mut seen = [false; L];
        let mut k = 0;
        while k < L && k < order.len() {
            let (idx, p) = order[k];
            assert!(idx < L);
            assert!(!seen[idx]);
            seen[idx] = true;
            assert!(parent[idx] == p);
            if p != L {
                assert!(p < L && seen[p] && is_scope[p]);
            }
            k += 1;
        }
        let mut j = 0;
        while j < L {
            if parent[j] == L {
                assert!(seen[j]);
            }
            j += 1;
        }
        L == 3 && order.len() == L && order.get(2).is_some_and(|o| o.1 != L)
    }
}
