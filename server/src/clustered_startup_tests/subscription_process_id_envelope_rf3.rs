//! #4079: an RF=3 group mixing this release with a binary that lacks
//! `subscription-process-id-envelope-v1` (the previous release) never
//! commits or applies an entry carrying the `subscription_process_id`
//! envelope bit.
//!
//! #4062 ruled that no command-derived Raft version fence guards id-bearing
//! routed openings: the leader sets the envelope bit only once every member
//! advertises the capability (`cluster_capability_gate`), and the transport
//! (`required_features_for`) refuses to ship an entry carrying it to a peer
//! without the capability. This scenario drives the real cluster through a
//! routed subscription opening while node 2 withholds the capability and
//! shows no replica applies an id-bearing subscription (none latches
//! `subscription_process_id_latched`), and nothing requires the envelope
//! capability. Positive control: once node 2 upgrades and the gate opens,
//! the next routed opening carries the process id on every replica, so the
//! negative half observed the gate, not a path that never sets the bit.

use nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE as SPIE;

use super::rf3_harness::{applied_barrier, await_agreed_leaders, leader_view, shutdown};
use super::*;

const MSG: &str = "spie-rf3-catch";
const CATCHER: &str = "spie-rf3-catcher";

fn catcher() -> ProcessDefinition {
    ProcessBuilder::new(CATCHER)
        .start_event("s")
        .message_intermediate_catch_event("await", MSG, "=key")
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .expect("valid message-catch process")
}

/// Whether any partition replica on `node` applied an id-bearing
/// subscription (canonical or opening).
async fn any_latched(node: &ServerImpl) -> bool {
    for p in 0..3u64 {
        if node
            .engine_handle_for(p)
            .expect("replica")
            .with(|j| j.state().subscription_process_id_latched)
            .await
        {
            return true;
        }
    }
    false
}

/// The process id recorded on partition `p`'s replica on `node` for the
/// subscription with correlation key `key`, once one exists.
async fn subscription(node: &ServerImpl, p: u64, key: &str) -> Option<Option<String>> {
    let key = key.to_string();
    node.engine_handle_for(p)
        .expect("replica")
        .with(move |j| {
            j.state()
                .message_subscriptions
                .values()
                .find(|s| s.correlation_key == key)
                .map(|s| s.process_id.as_ref().map(|id| id.to_string()))
        })
        .await
}

/// Creates a catcher instance on partition 0 whose correlation key hashes
/// to partition 1 (so its canonical subscription is opened there by a
/// routed entry), and waits until every replica of both partitions holds
/// the subscription. Returns the process id each of them recorded.
async fn open_routed(nodes: [&ServerImpl; 3], nth: usize) -> Vec<Option<String>> {
    let key = (0..)
        .map(|i| format!("spie-rf3-{i}"))
        .filter(|k| nanobpmn_engine_core::subscription_partition(k, 3) == 1)
        .nth(nth)
        .expect("a key hashing to partition 1");
    let mut vars = std::collections::BTreeMap::new();
    vars.insert("key".to_string(), Value::Str(key.clone()));
    let RoutedApply::Applied(events) = nodes[0]
        .apply_routed_command(0, Command::create_instance_with(CATCHER, vars), None)
        .await
    else {
        panic!("the instance is created on partition 0's leader");
    };
    // The gateway routes the opening to the message partition, as the
    // REST create path does.
    nodes[0]
        .drive_subscription_routing(events.to_vec(), None)
        .await;
    for _ in 0..500 {
        let mut seen = Vec::new();
        for n in nodes {
            for p in [0u64, 1] {
                if let Some(id) = subscription(n, p, &key).await {
                    seen.push(id);
                }
            }
        }
        if seen.len() == 6 {
            return seen;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut last = Vec::new();
    for n in nodes {
        for p in 0..3u64 {
            last.push((p, subscription(n, p, &key).await));
        }
    }
    panic!("the routed subscription for {key} never reached every replica: {last:?}");
}

/// Waits until the envelope gate is open on every replica of both partitions,
/// asked through the exact predicate the batcher stamps entries with. After
/// it, the very next routed opening must carry the process id, whichever
/// replica leads.
async fn await_envelope_gate_open(nodes: [&ServerImpl; 3]) {
    let mut closed = Vec::new();
    for _ in 0..500 {
        closed.clear();
        for (i, n) in nodes.iter().enumerate() {
            for p in [0u64, 1] {
                let part = n.raft_registry().get(p).expect("replica");
                if !part.capability_gate_open(SPIE).await {
                    closed.push((i, p));
                }
            }
        }
        if closed.is_empty() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the envelope gate never opened on (node, partition) {closed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_lacking_the_envelope_capability_never_applies_the_bit() {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        true,
        // A withholding member keeps the cluster-wide gates closed, so
        // lenient completion must not wait on them.
        Some(ActivationPolicy::Always),
        None,
        vec![catcher()],
        None,
        Node2Binary::Withholding(&[SPIE]),
    )
    .await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    assert_eq!(leader_view(&n0, 0), Some(0), "node 0 leads partition 0");

    // Mixed group: the routed opening commits and applies on every replica,
    // the legacy member included, without the process id.
    let ids = open_routed(nodes, 0).await;
    assert!(
        ids.iter().all(Option::is_none),
        "an entry carrying the envelope bit was applied in a mixed group: {ids:?}"
    );
    applied_barrier(&nodes).await;
    for (i, n) in nodes.iter().enumerate() {
        assert!(
            !any_latched(n).await,
            "node {i} applied an id-bearing entry"
        );
        assert!(
            !n.peers.requires_feature(SPIE),
            "node {i} replicated an entry requiring {SPIE}"
        );
    }

    // Positive control: node 2 upgrades and re-handshakes. Once the gate
    // is open, a single routed opening carries the process id on every
    // replica (no retries: they would hide a propagation failure).
    n2.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    for (i, n) in nodes.iter().enumerate() {
        for peer in 0..3u32 {
            if peer as usize != i {
                n.peers.fail_node(peer).await;
                n.peers.heal_node(peer).await;
            }
        }
    }
    await_agreed_leaders(&nodes).await;
    await_envelope_gate_open(nodes).await;
    let upgraded = open_routed(nodes, 1).await;
    assert!(
        upgraded.iter().all(|id| id.as_deref() == Some(CATCHER)),
        "the first opening after the upgrade lacks the process id: {upgraded:?}"
    );
    for (i, n) in nodes.iter().enumerate() {
        assert!(
            any_latched(n).await,
            "node {i} holds the latch after upgrade"
        );
    }

    shutdown(nodes, handles).await;
}
