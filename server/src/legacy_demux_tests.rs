use super::*;

fn cv_created(name: &str) -> Event {
    Event::ClusterVariableCreated {
        tenant_id: None,
        name: name.to_string(),
        value: Value::Int(1),
        kind: nanobpmn_engine_core::ClusterVariableKind::Json,
        metadata: Default::default(),
        distributed: false,
        revision: 0,
    }
}

fn is_unattributed(err: &std::io::Error) -> bool {
    err.get_ref()
        .and_then(|e| e.downcast_ref::<seglog::UnattributedClusterVariableError>())
        .is_some()
}

/// PR #1670 review (#1657, ADR 0066): an untagged cluster-variable record
/// in a multi-partition legacy journal has no producing partition. The
/// demux must fail closed with the typed error — never broadcast it into
/// partitions whose fan-out copy may never have committed — in BOTH the
/// single-node (every partition owned) and clustered (subset) layouts.
#[test]
fn legacy_demux_fails_closed_on_multi_partition_cluster_variables() {
    for owned in [vec![0, 1, 2], vec![0, 2]] {
        let err = demux_legacy_shared_log(vec![cv_created("x")], owned, 3)
            .expect_err("unattributable cluster-variable record must fail closed");
        assert!(is_unattributed(&err), "{err}");
    }
}

/// Single-partition legacy is unaffected: every record is partition 0's.
#[test]
fn legacy_demux_single_partition_keeps_cluster_variables() {
    let demuxed = demux_legacy_shared_log(vec![cv_created("x")], vec![0], 1)
        .expect("single-partition legacy is attributable");
    assert_eq!(demuxed[&0].len(), 1);
}

/// An instance-keyed event routes to its owning partition only.
#[test]
fn legacy_demux_routes_keyed_events_to_their_owning_partition() {
    let keyed = Event::ProcessInstanceCreated {
        instance_key: nanobpmn_engine_core::compose_key(2, 9),
        process_id: "p".to_string(),
        variables: Default::default(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let demuxed = demux_legacy_shared_log(vec![keyed], vec![0, 1, 2], 3).expect("demux");
    assert!(demuxed[&0].is_empty() && demuxed[&1].is_empty());
    assert_eq!(demuxed[&2].len(), 1);
}

/// PR #1786 review (#1434): a partition-0 message-start correlation may
/// carry a message key minted on partition 3 (one key per publication). A
/// node owning only partitions 0 and 2 must keep it on partition 0 — the
/// shared message key never names the record's owner.
#[test]
fn legacy_demux_ignores_a_foreign_shared_message_key() {
    let record = Event::MessageStartEventCorrelated {
        message_key: nanobpmn_engine_core::compose_key(3, 1),
        subscription_key: nanobpmn_engine_core::compose_key(0, 1),
        process_definition_key: nanobpmn_engine_core::compose_key(0, 1),
        process_id: "p".to_string(),
        instance_key: nanobpmn_engine_core::compose_key(0, 2),
        element_id: "s".into(),
        message_name: "m".to_string(),
        correlation_key: "c".to_string(),
        lock_partition: None,
    };
    let demuxed = demux_legacy_shared_log(vec![record], vec![0, 2], 4).expect("demux");
    assert_eq!(demuxed[&0].len(), 1, "kept on its producing partition");
    assert!(demuxed[&2].is_empty());
}

/// Clustered layout: a keyed event for a partition this node does not own
/// is dropped (its owner replays it from its own journal).
#[test]
fn legacy_demux_clustered_drops_unowned() {
    let keyed_unowned = Event::ProcessInstanceCreated {
        instance_key: nanobpmn_engine_core::compose_key(1, 9),
        process_id: "p".to_string(),
        variables: Default::default(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let demuxed = demux_legacy_shared_log(vec![keyed_unowned], vec![0, 2], 3).expect("demux");
    assert!(
        demuxed.values().all(Vec::is_empty),
        "the unowned partition's keyed event is dropped"
    );
}

/// PR #1670 review (journal ordering): the legacy single-node
/// multi-partition boot must emit its journals in ASCENDING partition-id
/// order — `Partitions::new` requires `handles[i]` to own partition `i`,
/// and the engine actors spawn from that vector in order. Collecting the
/// demux HashMap directly orders the journals arbitrarily, so a restart
/// could route every keyed command to the wrong engine. This pins the
/// ordering contract the boot loop relies on: mapping partition ids
/// `0..partitions` through the demuxed map yields each partition's own
/// events at its own index, for every partition, regardless of map
/// iteration order.
#[test]
fn legacy_recovery_journals_are_indexed_by_partition_id() {
    let keyed = |p: u64| Event::ProcessInstanceCreated {
        instance_key: nanobpmn_engine_core::compose_key(p, 9),
        process_id: "p".to_string(),
        variables: Default::default(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let partitions = 4u64;
    let events = vec![keyed(3), keyed(0), keyed(2), keyed(1)];
    let mut per_partition =
        demux_legacy_shared_log(events, (0..partitions).collect(), partitions).expect("demux");
    // The exact construction the boot path performs: index i must hold
    // partition i's events.
    let journals: Vec<(u64, Vec<Event>)> = (0..partitions)
        .map(|p| (p, per_partition.remove(&p).unwrap_or_default()))
        .collect();
    for (i, (p, evs)) in journals.iter().enumerate() {
        assert_eq!(*p, i as u64, "handles[{i}] must own partition {i}");
        let keyed_count = evs
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
            .count();
        assert_eq!(
            keyed_count, 1,
            "partition {i} replays exactly its own keyed event"
        );
    }
}
