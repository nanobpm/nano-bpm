//! #3723: the read-model orphan sweep judges only authoritative live sets.

use super::*;

#[test]
fn candidates_of_uncollected_partitions_are_never_retire_candidates() {
    let k = |p: u64, l: u64| nanobpmn_engine_core::compose_key(p, l);
    // Partition 1's handle was unavailable: only partitions 0 and 2 collected.
    let collected: std::collections::BTreeSet<u64> = [0, 2].into_iter().collect();
    let mut keys = vec![k(0, 5), k(1, 7), k(2, 9), k(3, 1)];
    keys.retain(|key| orphan_candidate_in_collected(*key, &collected));
    assert_eq!(keys, vec![k(0, 5), k(2, 9)]);
    assert!(!orphan_candidate_in_collected(k(1, 7), &Default::default()));
}

#[test]
fn only_collected_keys_absent_from_the_live_set_are_suspects() {
    let k = |p: u64, l: u64| nanobpmn_engine_core::compose_key(p, l);
    let collected: std::collections::BTreeSet<u64> = [0].into_iter().collect();
    let live: std::collections::BTreeSet<Key> = [k(0, 5)].into_iter().collect();
    assert!(!is_orphan_suspect(k(0, 5), &live, &collected), "running");
    assert!(is_orphan_suspect(k(0, 6), &live, &collected), "orphan");
    assert!(
        !is_orphan_suspect(k(1, 7), &live, &collected),
        "uncollected partition"
    );
}

#[test]
fn sweep_is_barred_until_recovery_is_authoritative() {
    // Raft bootstrap still pending (delayed): not authoritative yet.
    assert!(!orphan_sweep_admitted(false, false, 0));
    // A member failed to host (failed bootstrap): barred even if settled.
    assert!(!orphan_sweep_admitted(true, true, 0));
    assert!(!orphan_sweep_admitted(false, true, 0));
    // Not quiescent.
    assert!(!orphan_sweep_admitted(true, false, 1));
    // Recovered and quiescent.
    assert!(orphan_sweep_admitted(true, false, 0));
}

#[test]
fn restore_delta_inverts_reconcile_delta() {
    for adjusts in [false, true] {
        for n in [0usize, 1, 7] {
            assert_eq!(
                restore_inflight_delta(adjusts, n),
                -reconcile_inflight_delta(adjusts, n)
            );
        }
    }
    assert_eq!(restore_inflight_delta(true, 3), 3);
    assert_eq!(restore_inflight_delta(false, 3), 0);
}

#[test]
fn recovering_or_repair_pending_partitions_are_not_reconciled() {
    // A recovery receiver awaiting the leader's snapshot has a diverged journal.
    assert!(!partition_reconcile_ready(true, false));
    // A recovered partition whose deferred `restore_live_completed` repair has
    // not run yet must not be judged before its repair.
    assert!(!partition_reconcile_ready(false, true));
    assert!(!partition_reconcile_ready(true, true));
    assert!(partition_reconcile_ready(false, false));
}

#[test]
fn restore_gauge_lands_before_a_later_completion_decrement() {
    // Gauge at zero; a restore of one instance publishes +1 before the closure
    // returns, so the instance's later completion decrement nets back to zero
    // instead of saturating first and leaving a phantom count of one.
    let gauge = AtomicUsize::new(0);
    let restored = restore_then_publish(&gauge, true, || {
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
        1
    });
    assert_eq!(restored, 1);
    assert_eq!(gauge.load(Ordering::Relaxed), 1);
    inflight_saturating_add_signed(&gauge, -1);
    assert_eq!(gauge.load(Ordering::Relaxed), 0);
    // Remote-owned gauge: no adjustment.
    assert_eq!(restore_then_publish(&gauge, false, || 4), 4);
    assert_eq!(gauge.load(Ordering::Relaxed), 0);
}

/// #3723 review: a rebuild (lifecycle lock EXCLUSIVE) in flight between the
/// readiness check and the actor capture must keep the partition out of the
/// collected set, and a collection in flight must hold off the rebuild.
#[tokio::test]
async fn collection_is_bound_to_one_engine_lifecycle_generation() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let handles = server.engine.all();
    assert!(handles.len() > 1);
    let rebuild = handles[1].lifecycle_exclusive().await;
    let (_, _, collected) = server.collect_hosted_live_sets(false).await;
    assert!(collected.contains(&0));
    assert!(
        !collected.contains(&1),
        "a partition mid-rebuild must not be collected"
    );
    drop(rebuild);
    let (_, _, collected) = server.collect_hosted_live_sets(false).await;
    assert!(collected.contains(&1));

    // While a lease is held, a rebuild cannot take the lifecycle exclusive.
    let (handle, lease) = server
        .lease_authoritative_partition(1)
        .await
        .expect("partition 1 is authoritative");
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            handle.lifecycle_exclusive()
        )
        .await
        .is_err(),
        "a rebuild must wait for the in-flight capture/repair"
    );
    drop(lease);
}
