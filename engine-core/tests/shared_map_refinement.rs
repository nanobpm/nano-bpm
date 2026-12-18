//! Refinement test for `SharedMap` / `SharedSet` (#3220): random operation
//! sequences run against both the persistent B-tree and `std::collections`
//! `BTreeMap` / `BTreeSet`, and every observation (return values, iteration in
//! both directions, ranges, lengths) must agree. Clones taken mid-sequence must
//! stay frozen while the original keeps mutating (structural sharing never
//! leaks a write). Under `serde`, both must serialize to identical bytes.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use nanobpmn_engine_core::shared_map::{SharedMap, SharedSet};
use proptest::prelude::*;

#[derive(Clone, Debug)]
enum Op {
    Insert(u16, u32),
    Remove(u16),
    GetMut(u16, u32),
    Entry(u16, u32),
    PopFirst,
    PopLast,
    Retain(u16),
    RetainMut(u16),
    Snapshot,
    Range(Bound<u16>, Bound<u16>),
}

fn bound() -> impl Strategy<Value = Bound<u16>> {
    prop_oneof![
        Just(Bound::Unbounded),
        (0u16..600).prop_map(Bound::Included),
        (0u16..600).prop_map(Bound::Excluded),
    ]
}

fn op() -> impl Strategy<Value = Op> {
    // A small key space forces collisions, deep trees and many merges.
    prop_oneof![
        8 => (0u16..600, any::<u32>()).prop_map(|(k, v)| Op::Insert(k, v)),
        5 => (0u16..600).prop_map(Op::Remove),
        2 => (0u16..600, any::<u32>()).prop_map(|(k, v)| Op::GetMut(k, v)),
        2 => (0u16..600, any::<u32>()).prop_map(|(k, v)| Op::Entry(k, v)),
        1 => Just(Op::PopFirst),
        1 => Just(Op::PopLast),
        1 => (2u16..9).prop_map(Op::Retain),
        1 => (2u16..9).prop_map(Op::RetainMut),
        1 => Just(Op::Snapshot),
        2 => (bound(), bound()).prop_map(|(a, b)| Op::Range(a, b)),
    ]
}

fn valid(a: Bound<u16>, b: Bound<u16>) -> bool {
    // BTreeMap::range panics on start > end (or equal excluded bounds).
    let v = |x: Bound<u16>| match x {
        Bound::Included(v) | Bound::Excluded(v) => Some(v),
        Bound::Unbounded => None,
    };
    match (v(a), v(b)) {
        (Some(s), Some(e)) => {
            s < e || (s == e && !matches!((a, b), (Bound::Excluded(_), Bound::Excluded(_))))
        }
        _ => true,
    }
}

fn assert_same(s: &SharedMap<u16, u32>, b: &BTreeMap<u16, u32>) {
    assert_eq!(s.len(), b.len());
    assert_eq!(s.is_empty(), b.is_empty());
    assert!(s.iter().eq(b.iter()));
    assert!(s.iter().rev().eq(b.iter().rev()));
    assert_eq!(s.first_key_value(), b.first_key_value());
    assert_eq!(s.last_key_value(), b.last_key_value());
    // Interleaved front/back iteration meets exactly once.
    let (mut si, mut bi) = (s.iter(), b.iter());
    loop {
        let (x, y) = (si.next(), bi.next());
        assert_eq!(x, y);
        let (x2, y2) = (si.next_back(), bi.next_back());
        assert_eq!(x2, y2);
        if y.is_none() && y2.is_none() {
            break;
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn shared_map_refines_btreemap(ops in prop::collection::vec(op(), 0..1500)) {
        let mut s: SharedMap<u16, u32> = SharedMap::new();
        let mut b: BTreeMap<u16, u32> = BTreeMap::new();
        let mut frozen: Vec<(SharedMap<u16, u32>, BTreeMap<u16, u32>)> = Vec::new();
        for o in ops {
            match o {
                Op::Insert(k, v) => prop_assert_eq!(s.insert(k, v), b.insert(k, v)),
                Op::Remove(k) => prop_assert_eq!(s.remove(&k), b.remove(&k)),
                Op::GetMut(k, v) => {
                    let (x, y) = (s.get_mut(&k), b.get_mut(&k));
                    prop_assert_eq!(x.is_some(), y.is_some());
                    if let (Some(x), Some(y)) = (x, y) {
                        *x = v;
                        *y = v;
                    }
                }
                Op::Entry(k, v) => {
                    *s.entry(k).or_insert(0) ^= v;
                    *b.entry(k).or_insert(0) ^= v;
                }
                Op::PopFirst => prop_assert_eq!(s.pop_first(), b.pop_first()),
                Op::PopLast => prop_assert_eq!(s.pop_last(), b.pop_last()),
                Op::Retain(m) => {
                    s.retain(|k, v| k % m != 0 && *v % 7 != 0);
                    b.retain(|k, v| k % m != 0 && *v % 7 != 0);
                }
                Op::RetainMut(m) => {
                    s.retain_mut(|k, v| { *v = v.wrapping_add(1); k % m != 0 });
                    b.retain(|k, v| { *v = v.wrapping_add(1); k % m != 0 });
                }
                Op::Snapshot => frozen.push((s.clone(), b.clone())),
                Op::Range(lo, hi) => {
                    if !valid(lo, hi) {
                        // Invalid bounds: both reject (panic) or, on an empty
                        // map, both answer nothing; never out-of-range entries.
                        let sp = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| s.range((lo, hi)).map(|(k, v)| (*k, *v)).collect::<Vec<_>>()));
                        let bp = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| b.range((lo, hi)).map(|(k, v)| (*k, *v)).collect::<Vec<_>>()));
                        // (std's empty-map answer depends on whether it still
                        // holds an allocated root, so compare non-empty maps.)
                        if !b.is_empty() {
                            prop_assert_eq!(sp.ok(), bp.ok());
                        } else {
                            prop_assert_eq!(sp.ok(), Some(Vec::new()));
                        }
                    } else {
                        prop_assert!(s.range((lo, hi)).eq(b.range((lo, hi))));
                        prop_assert!(s.range((lo, hi)).rev().eq(b.range((lo, hi)).rev()));
                        let mut sr = s.range((lo, hi));
                        let mut br = b.range((lo, hi));
                        loop {
                            let (x, y) = (sr.next(), br.next());
                            prop_assert_eq!(x, y);
                            let (x2, y2) = (sr.next_back(), br.next_back());
                            prop_assert_eq!(x2, y2);
                            if y.is_none() && y2.is_none() {
                                break;
                            }
                        }
                    }
                }
            }
            prop_assert_eq!(s.len(), b.len());
            if let Err(e) = s.check_invariants() {
                return Err(TestCaseError::fail(format!("invariant broken: {e}")));
            }
        }
        assert_same(&s, &b);
        prop_assert!(s.values_mut().map(|v| *v).eq(b.values().copied()));
        prop_assert_eq!(s.clone().into_iter().collect::<Vec<_>>(), b.clone().into_iter().collect::<Vec<_>>());
        for (fs, fb) in &frozen {
            assert_same(fs, fb);
            prop_assert_eq!(fs.check_invariants(), Ok(()));
        }
    }

    #[test]
    fn shared_set_refines_btreeset(ops in prop::collection::vec((any::<bool>(), 0u16..400), 0..1500)) {
        let mut s: SharedSet<u16> = SharedSet::new();
        let mut b: BTreeSet<u16> = BTreeSet::new();
        for (ins, k) in ops {
            if ins {
                prop_assert_eq!(s.insert(k), b.insert(k));
            } else {
                prop_assert_eq!(s.remove(&k), b.remove(&k));
            }
            prop_assert_eq!(s.contains(&k), b.contains(&k));
            prop_assert_eq!(s.check_invariants(), Ok(()));
        }
        prop_assert!(s.iter().eq(b.iter()));
        prop_assert!(s.range(100..300).eq(b.range(100..300)));
        prop_assert_eq!(s.first(), b.first());
        prop_assert_eq!(s.last(), b.last());
    }
}

/// Node capacity (`MAX` in `shared_map.rs`); boundary tests size maps around
/// multiples of it so splits, merges and borrows happen at the edges (#3578).
const CAP: u16 = 32;

/// Sizes straddling the leaf, two-level and three-level split thresholds.
fn boundary_size() -> impl Strategy<Value = u16> {
    prop_oneof![
        (0u16..=3).prop_map(|d| CAP - 2 + d),         // one leaf -> two
        (0u16..=8).prop_map(|d| CAP / 4 * 2 - 4 + d), // two MIN-ish leaves
        (0u16..=6).prop_map(|d| CAP * CAP - 3 + d),   // two -> three levels
        (0u16..=6).prop_map(|d| CAP * 2 - 3 + d),
        0u16..2200,
    ]
}

#[derive(Clone, Debug)]
enum BOp {
    /// Remove a contiguous run of keys (drains leaves to force merges/borrows).
    RemoveRun(u16, u16),
    /// Insert a contiguous run of keys (fills leaves to force splits).
    InsertRun(u16, u16),
    /// Remove every `step`-th key, thinning all leaves at once.
    Thin(u16, u16),
    PopFirst(u16),
    PopLast(u16),
    Snapshot,
}

fn bop() -> impl Strategy<Value = BOp> {
    prop_oneof![
        3 => (0u16..2400, 1u16..80).prop_map(|(a, n)| BOp::RemoveRun(a, n)),
        3 => (0u16..2400, 1u16..80).prop_map(|(a, n)| BOp::InsertRun(a, n)),
        1 => (2u16..6, 0u16..6).prop_map(|(s, o)| BOp::Thin(s, o)),
        1 => (1u16..40).prop_map(BOp::PopFirst),
        1 => (1u16..40).prop_map(BOp::PopLast),
        1 => Just(BOp::Snapshot),
    ]
}

/// Every range whose ends fall on or next to a leaf edge of a dense map.
fn check_edge_ranges(s: &SharedMap<u16, u32>, b: &BTreeMap<u16, u32>) {
    let keys: Vec<u16> = b.keys().copied().collect();
    let mut edges: Vec<u16> = Vec::new();
    for i in (0..keys.len()).step_by(usize::from(CAP / 4)) {
        let k = keys[i];
        edges.extend([k.saturating_sub(1), k, k.saturating_add(1)]);
    }
    edges.sort_unstable();
    edges.dedup();
    for (i, &lo) in edges.iter().enumerate() {
        for &hi in edges.iter().skip(i).step_by(3) {
            assert!(s.range(lo..hi).eq(b.range(lo..hi)), "{lo}..{hi}");
            assert!(
                s.range(lo..=hi).rev().eq(b.range(lo..=hi).rev()),
                "{lo}..={hi}"
            );
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Maps sized around the branching factor, then edited by runs that
    /// overflow and drain whole leaves: every step keeps the structural
    /// invariants, agrees with `BTreeMap`, and leaves snapshots frozen.
    #[test]
    fn capacity_boundaries_keep_invariants(n in boundary_size(), ops in prop::collection::vec(bop(), 0..40)) {
        let mut s: SharedMap<u16, u32> = SharedMap::new();
        let mut b: BTreeMap<u16, u32> = BTreeMap::new();
        // Build by insertion (splits), not bulk collect, half of the time.
        if n % 2 == 0 {
            for k in 0..n { s.insert(k, u32::from(k)); b.insert(k, u32::from(k)); }
        } else {
            b = (0..n).map(|k| (k, u32::from(k))).collect();
            s = b.clone().into();
        }
        prop_assert_eq!(s.check_invariants(), Ok(()));
        let mut frozen = Vec::new();
        for o in ops {
            match o {
                BOp::RemoveRun(a, len) => for k in a..a.saturating_add(len) {
                    prop_assert_eq!(s.remove(&k), b.remove(&k));
                    prop_assert_eq!(s.check_invariants(), Ok(()));
                },
                BOp::InsertRun(a, len) => for k in a..a.saturating_add(len) {
                    prop_assert_eq!(s.insert(k, 1), b.insert(k, 1));
                    prop_assert_eq!(s.check_invariants(), Ok(()));
                },
                BOp::Thin(step, off) => {
                    s.retain(|k, _| k % step != off % step);
                    b.retain(|k, _| k % step != off % step);
                }
                BOp::PopFirst(c) => for _ in 0..c {
                    prop_assert_eq!(s.pop_first(), b.pop_first());
                    prop_assert_eq!(s.check_invariants(), Ok(()));
                },
                BOp::PopLast(c) => for _ in 0..c {
                    prop_assert_eq!(s.pop_last(), b.pop_last());
                    prop_assert_eq!(s.check_invariants(), Ok(()));
                },
                BOp::Snapshot => frozen.push((s.clone(), b.clone())),
            }
            prop_assert_eq!(s.check_invariants(), Ok(()));
            prop_assert_eq!(s.len(), b.len());
        }
        assert_same(&s, &b);
        check_edge_ranges(&s, &b);
        for (fs, fb) in &frozen {
            prop_assert_eq!(fs.check_invariants(), Ok(()));
            assert_same(fs, fb);
        }
    }
}

/// Exhaustive: for every size up to just past two full levels' first split
/// and every single-key removal position, the tree stays valid (merges and
/// borrows at each leaf edge) and refines `BTreeMap`.
#[test]
fn exhaustive_single_removal_around_capacity() {
    let sizes = (0..=CAP * 3).chain(CAP * CAP - 2..=CAP * CAP + 2);
    for n in sizes {
        let base: SharedMap<u16, u32> = (0..n).map(|k| (k, u32::from(k))).collect();
        base.check_invariants().unwrap();
        for k in 0..n {
            let mut s = base.clone();
            assert_eq!(s.remove(&k), Some(u32::from(k)));
            s.check_invariants()
                .unwrap_or_else(|e| panic!("n={n} remove {k}: {e}"));
            assert_eq!(s.len(), usize::from(n) - 1);
            assert!(s.keys().copied().eq((0..n).filter(|x| *x != k)));
            assert_eq!(base.len(), usize::from(n), "clone stays frozen");
        }
    }
}

/// Exhaustive: draining a map key by key from the front, the back and the
/// middle keeps the invariants at every step, shrinking through every depth.
#[test]
fn exhaustive_drain_through_every_depth() {
    let n = CAP * CAP + CAP + 1;
    let full: SharedMap<u16, u32> = (0..n).map(|k| (k, 0)).collect();
    assert_eq!(full.depth(), 2, "{n} entries span three levels");
    let orders: [Vec<u16>; 3] = [
        (0..n).collect(),
        (0..n).rev().collect(),
        (0..n).map(|i| (i * 37) % n).collect(), // 37 is coprime to n
    ];
    for order in orders {
        let mut s = full.clone();
        let mut ins = SharedMap::new();
        for &k in &order {
            assert_eq!(s.remove(&k), Some(0));
            s.check_invariants()
                .unwrap_or_else(|e| panic!("remove {k}: {e}"));
            ins.insert(k, 0);
            ins.check_invariants()
                .unwrap_or_else(|e| panic!("insert {k}: {e}"));
        }
        assert!(s.is_empty());
        assert_eq!(s.depth(), 0);
        assert_eq!(ins, full);
    }
    full.check_invariants().unwrap();
}

/// Snapshots must stay byte-identical whichever collection backs a field.
#[cfg(feature = "serde")]
#[test]
fn serde_is_byte_identical_to_std() {
    let b: BTreeMap<u64, String> = (0..500u64)
        .map(|i| (i * 7 % 1000, format!("v{i}")))
        .collect();
    let s: SharedMap<u64, String> = b.clone().into();
    assert_eq!(
        serde_json::to_string(&s).unwrap(),
        serde_json::to_string(&b).unwrap()
    );
    let back: SharedMap<u64, String> =
        serde_json::from_str(&serde_json::to_string(&b).unwrap()).unwrap();
    assert_eq!(back, s);

    let bs: BTreeSet<(u64, u64)> = (0..300u64).map(|i| (i % 17, i)).collect();
    let ss: SharedSet<(u64, u64)> = bs.clone().into();
    assert_eq!(
        serde_json::to_string(&ss).unwrap(),
        serde_json::to_string(&bs).unwrap()
    );
    let back: SharedSet<(u64, u64)> =
        serde_json::from_str(&serde_json::to_string(&bs).unwrap()).unwrap();
    assert_eq!(back, ss);
}

/// A value that counts its deep clones, to prove which writes copy payloads.
#[derive(Debug, PartialEq, Eq)]
struct Counted(u32, std::rc::Rc<std::cell::Cell<usize>>);

impl Clone for Counted {
    fn clone(&self) -> Self {
        self.1.set(self.1.get() + 1);
        Counted(self.0, self.1.clone())
    }
}

fn counted_map(n: u16) -> (SharedMap<u16, Counted>, std::rc::Rc<std::cell::Cell<usize>>) {
    let c = std::rc::Rc::new(std::cell::Cell::new(0));
    let m = (0..n)
        .map(|k| (k, Counted(u32::from(k), c.clone())))
        .collect();
    c.set(0);
    (m, c)
}

/// The first write to a leaf shared with a snapshot copies only the written
/// value, never its unchanged neighbours.
#[test]
fn shared_leaf_write_does_not_clone_neighbours() {
    let (mut m, clones) = counted_map(1000);
    let snap = m.clone();
    m.get_mut(&500).unwrap().0 = 7;
    assert_eq!(clones.get(), 1, "only the written value is copied");
    *m.entry(501).or_insert(Counted(0, clones.clone())) = Counted(9, clones.clone());
    assert_eq!(clones.get(), 2, "entry() copies only its own value");
    // insert/remove hand back the old owned value, which the snapshot still
    // shares: that one value is copied, never its leaf neighbours.
    m.insert(502, Counted(3, clones.clone()));
    assert_eq!(clones.get(), 3);
    m.remove(&503);
    assert_eq!(clones.get(), 4);
    assert_eq!(snap.get(&500).unwrap().0, 500);
    assert_eq!(snap.get(&501).unwrap().0, 501);
    assert_eq!(snap.get(&503).unwrap().0, 503);
}

/// A read-only `retain` on a snapshot-shared map copies no value.
#[test]
fn read_only_retain_does_not_clone_values() {
    let (mut m, clones) = counted_map(1000);
    let snap = m.clone();
    m.retain(|k, _| k % 100 != 0);
    assert_eq!(clones.get(), 0);
    assert_eq!(m.len(), 990);
    assert_eq!(snap.len(), 1000);
}

/// A selective update on a snapshot-shared map copies only the selected
/// values, never the unmatched ones it scanned past.
#[test]
fn update_where_clones_only_matches() {
    let (mut m, clones) = counted_map(1000);
    let snap = m.clone();
    let mut seen = Vec::new();
    m.update_where(
        |k, _| k % 100 == 0,
        |k, v| {
            seen.push(*k);
            v.0 += 1;
        },
    );
    assert_eq!(clones.get(), 10, "only the 10 matches are copied");
    assert_eq!(seen, (0..10).map(|i| i * 100).collect::<Vec<u16>>());
    assert_eq!(m.get(&100).unwrap().0, 101);
    assert_eq!(snap.get(&100).unwrap().0, 100);
    assert_eq!(m.get(&101).unwrap().0, 101);
}

/// A per-instance index whose inner set is itself shared: adding one key to
/// one instance's set copies neither the other instances' sets nor that set's
/// whole contents.
#[test]
fn nested_shared_set_insert_is_shallow() {
    let mut by_instance: SharedMap<u64, SharedSet<u64>> = SharedMap::new();
    for i in 0..10u64 {
        by_instance.insert(i, (0..10_000u64).collect());
    }
    let snap = by_instance.clone();
    by_instance.entry(3).or_default().insert(99_999);
    assert!(by_instance[&3].contains(&99_999));
    assert!(!snap[&3].contains(&99_999));
    assert_eq!(snap[&3].len(), 10_000);
    assert_eq!(by_instance[&3].len(), 10_001);
}

/// A key whose `Ord` ignores metadata: entry accessors return the STORED key.
#[derive(Clone, Debug)]
struct Tagged(u16, &'static str);
impl PartialEq for Tagged {
    fn eq(&self, o: &Self) -> bool {
        self.0 == o.0
    }
}
impl Eq for Tagged {}
impl PartialOrd for Tagged {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Tagged {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.cmp(&o.0)
    }
}

#[test]
fn occupied_entry_key_is_the_stored_key() {
    let mut s: SharedMap<Tagged, u8> = SharedMap::new();
    let mut b: BTreeMap<Tagged, u8> = BTreeMap::new();
    s.insert(Tagged(1, "stored"), 0);
    b.insert(Tagged(1, "stored"), 0);
    let se = s.entry(Tagged(1, "lookup"));
    let be = b.entry(Tagged(1, "lookup"));
    assert_eq!(se.key().1, be.key().1);
    assert_eq!(se.key().1, "stored");
    match se {
        nanobpmn_engine_core::shared_map::Entry::Occupied(o) => assert_eq!(o.key().1, "stored"),
        nanobpmn_engine_core::shared_map::Entry::Vacant(_) => panic!("present"),
    }
}

/// Invalid range bounds are rejected (as `BTreeMap` does), never answered
/// with entries outside the range.
#[test]
fn invalid_ranges_are_rejected() {
    let s: SharedMap<u16, u16> = (0..10).map(|k| (k, k)).collect();
    let empty: SharedMap<u16, u16> = SharedMap::new();
    let cases = [
        (Bound::Included(8), Bound::Excluded(3)),
        (Bound::Excluded(8), Bound::Included(3)),
        (Bound::Excluded(5), Bound::Excluded(5)),
    ];
    for (lo, hi) in cases {
        let r = std::panic::catch_unwind(|| s.range((lo, hi)).count());
        assert!(r.is_err(), "{lo:?}..{hi:?} must be rejected");
        let b: BTreeMap<u16, u16> = (0..10).map(|k| (k, k)).collect();
        assert!(std::panic::catch_unwind(|| b.range((lo, hi)).count()).is_err());
        // Like BTreeMap, an empty map has nothing to yield either way.
        assert_eq!(empty.range((lo, hi)).count(), 0);
    }
}

/// A bulk `retain` (most entries rejected) rebuilds the tree, which must stay
/// a valid B+-tree: every later operation still refines `BTreeMap`, and a
/// snapshot taken before the purge is untouched.
#[test]
fn bulk_retain_rebuild_stays_consistent() {
    for n in [0u16, 1, 31, 32, 33, 64, 65, 1000, 5000] {
        for m in [1u16, 2, 3, 7, 50] {
            let mut s: SharedMap<u16, u32> = (0..n).map(|k| (k, u32::from(k))).collect();
            let mut b: BTreeMap<u16, u32> = (0..n).map(|k| (k, u32::from(k))).collect();
            let snap = s.clone();
            s.retain(|k, _| k % m == 0 && *k % 3 != 1);
            b.retain(|k, _| k % m == 0 && *k % 3 != 1);
            s.check_invariants().unwrap();
            assert_same(&s, &b);
            for k in (0..n).step_by(3) {
                assert_eq!(s.remove(&k), b.remove(&k));
                assert_eq!(
                    s.insert(k.wrapping_add(1), 1),
                    b.insert(k.wrapping_add(1), 1)
                );
            }
            assert_same(&s, &b);
            assert_eq!(snap.len(), usize::from(n));
            assert!(snap
                .iter()
                .map(|(k, v)| (*k, *v))
                .eq((0..n).map(|k| (k, u32::from(k)))));
        }
    }
}

/// A bulk `retain` on a snapshot-shared map copies no value either.
#[test]
fn bulk_retain_does_not_clone_values() {
    let (mut m, clones) = counted_map(1000);
    let snap = m.clone();
    m.retain(|k, _| k % 2 == 0);
    assert_eq!(clones.get(), 0);
    assert_eq!(m.len(), 500);
    assert_eq!(snap.len(), 1000);
}

/// The owning iterator is lazy: consuming a prefix of a snapshot-shared map
/// copies only (about) the leaves it reached, never the whole map.
#[test]
fn into_iter_is_lazy() {
    let (m, clones) = counted_map(5000);
    let snap = m.clone();
    let mut it = m.into_iter();
    assert_eq!(it.len(), 5000);
    assert_eq!(it.next().unwrap().0, 0);
    assert_eq!(it.next_back().unwrap().0, 4999);
    assert_eq!(it.len(), 4998);
    assert_eq!(clones.get(), 2, "only the yielded values are copied");
    drop(it);
    assert_eq!(snap.len(), 5000);
    // Interleaved owning iteration agrees with BTreeMap.
    let b: BTreeMap<u16, u32> = (0..777).map(|k| (k, u32::from(k))).collect();
    let s: SharedMap<u16, u32> = b.clone().into_iter().collect();
    let _keep = s.clone();
    let (mut si, mut bi) = (s.into_iter(), b.into_iter());
    loop {
        let (x, y) = (si.next(), bi.next());
        assert_eq!(x, y);
        let (x2, y2) = (si.next_back(), bi.next_back());
        assert_eq!(x2, y2);
        if y.is_none() && y2.is_none() {
            break;
        }
    }
}

/// A key whose clones are counted, to observe copies of shared leaf entries.
#[derive(Debug)]
struct CountedKey(u16, std::rc::Rc<std::cell::Cell<usize>>);
impl Clone for CountedKey {
    fn clone(&self) -> Self {
        self.1.set(self.1.get() + 1);
        CountedKey(self.0, self.1.clone())
    }
}
impl PartialEq for CountedKey {
    fn eq(&self, o: &Self) -> bool {
        self.0 == o.0
    }
}
impl Eq for CountedKey {}
impl PartialOrd for CountedKey {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for CountedKey {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.0.cmp(&o.0)
    }
}

/// #3424: the owning iterator over a snapshot-shared map streams entries out
/// of the shared leaf one at a time: it copies only the entries it yields,
/// never buffering (key-cloning) the rest of the leaf it reached.
#[test]
fn into_iter_copies_only_yielded_entries_of_shared_leaves() {
    let c = std::rc::Rc::new(std::cell::Cell::new(0));
    let m: SharedMap<CountedKey, u32> = (0..5000u16)
        .map(|k| (CountedKey(k, c.clone()), u32::from(k)))
        .collect();
    let snap = m.clone();
    c.set(0);
    let mut it = m.into_iter();
    assert_eq!(it.next().unwrap().0 .0, 0);
    assert_eq!(it.next_back().unwrap().0 .0, 4999);
    assert_eq!(c.get(), 2, "only the yielded keys are copied");
    // Draining the rest copies each remaining key exactly once.
    let rest: Vec<u16> = it.map(|(k, _)| k.0).collect();
    assert_eq!(rest, (1..4999).collect::<Vec<_>>());
    assert_eq!(c.get(), 5000);
    assert_eq!(snap.len(), 5000);
    // Front and back meeting inside one shared leaf agree with BTreeMap.
    let small: SharedMap<u16, u32> = (0..20).map(|k| (k, u32::from(k))).collect();
    let _keep = small.clone();
    let mut it = small.into_iter();
    let mut got = Vec::new();
    while let Some((k, _)) = it.next() {
        got.push(k);
        if let Some((k, _)) = it.next_back() {
            got.push(k);
        }
    }
    got.sort_unstable();
    assert_eq!(got, (0..20).collect::<Vec<_>>());
}
