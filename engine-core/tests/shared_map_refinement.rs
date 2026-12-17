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
                    s.retain(|k, v| { *v = v.wrapping_add(1); k % m != 0 });
                    b.retain(|k, v| { *v = v.wrapping_add(1); k % m != 0 });
                }
                Op::Snapshot => frozen.push((s.clone(), b.clone())),
                Op::Range(lo, hi) => {
                    if valid(lo, hi) {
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
        }
        assert_same(&s, &b);
        prop_assert!(s.values_mut().map(|v| *v).eq(b.values().copied()));
        prop_assert_eq!(s.clone().into_iter().collect::<Vec<_>>(), b.clone().into_iter().collect::<Vec<_>>());
        for (fs, fb) in &frozen {
            assert_same(fs, fb);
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
        }
        prop_assert!(s.iter().eq(b.iter()));
        prop_assert!(s.range(100..300).eq(b.range(100..300)));
        prop_assert_eq!(s.first(), b.first());
        prop_assert_eq!(s.last(), b.last());
    }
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
