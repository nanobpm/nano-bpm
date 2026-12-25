use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use super::{StagedObserverLineages, reserve_handoff_unless_staged};

/// #3772 review: a hand-off admitted before staging blocks the staging
/// of its partition until the lease is released.
#[test]
fn an_admitted_handoff_blocks_staging_its_partition() {
    let gated = Mutex::new(HashMap::new());
    let set = Arc::new(Mutex::new(BTreeSet::new()));
    assert!(reserve_handoff_unless_staged(
        &gated,
        &set,
        0,
        Instant::now(),
        || false
    ));
    let staged = StagedObserverLineages::new(set.clone());
    assert!(!staged.stage_unless_handing_off(&gated, 0));
    assert!(!set.lock().unwrap().contains(&0));
    assert!(staged.stage_unless_handing_off(&gated, 1));
    gated.lock().unwrap().remove(&0);
    assert!(staged.stage_unless_handing_off(&gated, 0));
}

/// A staged partition refuses a hand-off lease; the guard's drop lifts
/// the refusal.
#[test]
fn a_staged_partition_refuses_a_handoff_lease() {
    let gated = Mutex::new(HashMap::new());
    let set = Arc::new(Mutex::new(BTreeSet::new()));
    let staged = StagedObserverLineages::new(set.clone());
    assert!(staged.stage_unless_handing_off(&gated, 0));
    assert!(!reserve_handoff_unless_staged(
        &gated,
        &set,
        0,
        Instant::now(),
        || false
    ));
    drop(staged);
    assert!(reserve_handoff_unless_staged(
        &gated,
        &set,
        0,
        Instant::now(),
        || false
    ));
}

/// #3772 review: a hand-off request delayed past the early guard until
/// publication cleared the staged flag is refused at lease acquisition,
/// and leaves no lease behind.
#[test]
fn a_published_promotion_refuses_a_delayed_handoff_lease() {
    let gated = Mutex::new(HashMap::new());
    let set = Arc::new(Mutex::new(BTreeSet::new()));
    assert!(!reserve_handoff_unless_staged(
        &gated,
        &set,
        0,
        Instant::now(),
        || true
    ));
    assert!(!gated.lock().unwrap().contains_key(&0));
}
