//! The deployment-set pin as a pure kernel (#2284).
//!
//! Deployed definitions reach partitions other than 0 outside their Raft log,
//! so two replicas of one partition can hold different definition sets. Any
//! command can resolve a definition: a create, a routed start, a migration
//! target, or a call-activity callee reached while completing a job. Instead of
//! pinning per command, the proposing leader stamps EVERY replicated entry
//! with its whole deployment set: a watermark (the highest deployed definition
//! key) and a digest of every deployed key at or below it. A replica applies
//! the entry only if its own keys at or below the watermark digest to the same
//! value; otherwise it fails closed and rebuilds.
//!
//! Definitions are only ever added, and their keys are allocated in increasing
//! order, so a definition that lands on a replica after the leader stamped the
//! entry has a key above the watermark and does not break the comparison.
//!
//! This module is the *decision* half; gathering the sorted key list from
//! `State` stays in [`Engine::deployment_set_stamp`](super::Engine). Keep it
//! dependency-free and in the subset Aeneas extracts (see AGENTS.md, "Write
//! Provable Code").

/// A leader's deployment-set stamp: the highest deployed definition key
/// (`0` when none) and a digest of every deployed key up to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeploymentSetStamp {
    pub watermark: u64,
    pub digest: u64,
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn mix(hash: u64, value: u64) -> u64 {
    let mut h = hash;
    let mut i: u32 = 0;
    while i < 8 {
        let byte = (value >> (i * 8)) & 0xff;
        h = (h ^ byte).wrapping_mul(FNV_PRIME);
        i += 1;
    }
    h
}

/// The digest of the keys in `sorted_keys` that are `<= watermark`, together
/// with their count. `sorted_keys` must be ascending and duplicate-free (the
/// collector guarantees it). Total: wrapping arithmetic, checked indexing.
pub fn digest_up_to(sorted_keys: &[u64], watermark: u64) -> u64 {
    let mut hash = FNV_OFFSET;
    let mut count: u64 = 0;
    let mut i = 0;
    while i < sorted_keys.len() {
        if let Some(key) = sorted_keys.get(i) {
            if *key > watermark {
                break;
            }
            hash = mix(hash, *key);
            count = count.wrapping_add(1);
        }
        i += 1;
    }
    mix(hash, count)
}

/// The stamp of a full, ascending, duplicate-free key list.
pub fn stamp_of(sorted_keys: &[u64]) -> DeploymentSetStamp {
    let watermark = match sorted_keys.last() {
        Some(key) => *key,
        None => 0,
    };
    DeploymentSetStamp {
        watermark,
        digest: digest_up_to(sorted_keys, watermark),
    }
}

/// Whether a replica holding `local_sorted_keys` holds exactly the leader's
/// deployment set up to the leader's watermark.
pub fn matches(leader: DeploymentSetStamp, local_sorted_keys: &[u64]) -> bool {
    digest_up_to(local_sorted_keys, leader.watermark) == leader.digest
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_sets_match_and_later_keys_are_ignored() {
        let leader = stamp_of(&[3, 7, 9]);
        assert_eq!(leader.watermark, 9);
        assert!(matches(leader, &[3, 7, 9]));
        assert!(matches(leader, &[3, 7, 9, 12]));
    }

    #[test]
    fn a_missing_or_extra_key_below_the_watermark_mismatches() {
        let leader = stamp_of(&[3, 7, 9]);
        assert!(!matches(leader, &[3, 9]), "gap in history");
        assert!(!matches(leader, &[3, 7]), "missing the latest");
        assert!(!matches(leader, &[3, 5, 7, 9]), "extra older key");
        assert!(!matches(leader, &[]), "empty replica");
    }

    #[test]
    fn the_empty_set_stamps_and_matches_an_empty_replica() {
        let leader = stamp_of(&[]);
        assert_eq!(leader.watermark, 0);
        assert!(matches(leader, &[]));
        assert!(
            matches(leader, &[4]),
            "a definition deployed after stamping"
        );
    }

    #[test]
    fn the_digest_is_order_and_count_sensitive_exhaustively_up_to_a_bound() {
        // Every subset of 1..=8 has a distinct digest at watermark 8.
        let mut seen = std::collections::BTreeSet::new();
        for mask in 0u32..256 {
            let keys: Vec<u64> = (1..=8u64).filter(|k| mask & (1 << (k - 1)) != 0).collect();
            assert!(seen.insert(digest_up_to(&keys, 8)), "collision at {keys:?}");
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// `matches` is total and reflexive for any short ascending key list.
    #[kani::proof]
    #[kani::unwind(10)]
    fn stamp_matches_its_own_set() {
        let a: u64 = kani::any();
        let b: u64 = kani::any();
        let c: u64 = kani::any();
        kani::assume(a < b && b < c);
        let keys = [a, b, c];
        let stamp = stamp_of(&keys);
        kani::cover!(stamp.watermark == c);
        assert!(matches(stamp, &keys));
    }
}
