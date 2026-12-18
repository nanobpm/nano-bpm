//! #2224: persisted message-delivery records (#1943) on a REAL RF=3 Raft
//! cluster.
//!
//! A buffered publication (`timeToLive` + `messageId`) whose correlation key
//! hashes off partition 0 is delivered to TWO partitions: the hash partition
//! (buffers it, dedups the `messageId`) and partition 0 (message-start
//! subscriptions). The partition-0 delivery can be left OWED by a crash
//! between the two; a retry with the same `messageId` then completes it under
//! the original key, and partition 0's replicated `MessageDeliveryRecorded`
//! rejects any later re-delivery. These tests drive that recovery through
//! three in-process nodes replicating every partition through Raft, across:
//!
//! - a crash of partition 0's leader while the fan-out runs,
//! - a crash of the GATEWAY after the hash partition applied (the owed
//!   dispatch persisted only in replicated state), retried through another
//!   gateway after partition 0's leader also crashed,
//! - a graceful leadership transfer of both target partitions,
//! - a restart: the leader's durable journal recovers the record.
//!
//! Each asserts that the owed dispatch is delivered **exactly once** (one
//! message-start instance — the process parks at a service task and holds
//! the #2137 lock, so a duplicate delivery would be journaled as a deferred
//! start, which `DeliveryView.deferred` counts),
//! the hash partition buffers it once, every further retry answers
//! ALREADY_EXISTS, and every replica of every partition ends identical.

use super::rf3_harness::{
    applied_barrier, await_agreed_leaders, cut, leader_view, node_id, rejoin, shutdown,
};
use super::*;

const MSG: &str = "delivery-probe";
const MESSAGE_ID: &str = "m-2224";
/// Long enough that no scenario outlives the window (an expired publication
/// would legitimately be deliverable again).
const TTL_MS: u64 = 600_000;
/// Bound on retrying a publication that answered a retryable error (503)
/// while a target partition re-elects.
const RETRY_ROUNDS: usize = 200;

/// `ms(message start MSG) -> work -> end`: a delivery to partition 0 starts
/// one instance, which waits on its job, so it stays observable (a completed
/// instance may be evicted from the resident state) and holds the #2137
/// lock: a duplicate delivery would be journaled as a deferred start.
fn starter_process() -> ProcessDefinition {
    ProcessBuilder::new("delivery-starter")
        .message_start_event("ms", MSG)
        .service_task("work", "delivery-work")
        .end_event("end")
        .connect("ms", "work")
        .connect("work", "end")
        .build()
        .expect("valid message-start process")
}

/// A correlation key whose hash partition is 1 (led by node 1 at boot), so a
/// publication targets partitions 1 and 0 on different leaders.
fn correlation_key() -> String {
    (0..)
        .map(|i| format!("order-2224-{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 3) == 1)
        .expect("a key hashing to partition 1")
}

fn buffering() -> MessageBuffering {
    MessageBuffering {
        synchronous_correlation: false,
        time_to_live: Some(TTL_MS),
        message_id: Some(MESSAGE_ID.into()),
        deadline: None,
    }
}

async fn publish(
    node: &ServerImpl,
    key: &str,
) -> Result<(Option<u64>, Option<u64>), CorrelateError> {
    node.publish_message_cluster(MSG.into(), key.into(), None, None, None, buffering())
        .await
}

fn is_already_exists(r: &Result<(Option<u64>, Option<u64>), CorrelateError>) -> bool {
    matches!(
        r,
        Err(CorrelateError::Engine(
            EngineError::MessageAlreadyExists { .. }
        ))
    )
}

/// Retries the same publication through `node` until it is no longer a
/// retryable 503 (a target re-electing), returning the settled outcome.
async fn publish_until_settled(
    node: &ServerImpl,
    key: &str,
) -> Result<(Option<u64>, Option<u64>), CorrelateError> {
    for _ in 0..RETRY_ROUNDS {
        let r = publish(node, key).await;
        if !matches!(r, Err(CorrelateError::SubscriptionOpenPending)) {
            return r;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("publication through node {} never settled", node_id(node));
}

/// What one node's replicas show of the publication: (message-start
/// instances on any partition, duplicate starts deferred on partition 0,
/// partition-0 delivery records, buffered copies on partition 1).
#[derive(Debug, PartialEq, Eq, Clone)]
struct DeliveryView {
    starts: usize,
    deferred: usize,
    records: usize,
    buffered: usize,
}

async fn delivery_view(node: &ServerImpl) -> DeliveryView {
    let (records, deferred) = node
        .engine_handle_for(0)
        .expect("replica of partition 0")
        .with(|j| {
            let s = j.state();
            (s.delivered_messages.len(), s.message_start_deferred.len())
        })
        .await;
    // A message start may place its instance on any partition.
    let mut starts = 0;
    for p in 0..3u64 {
        starts += node
            .engine_handle_for(p)
            .expect("replica")
            .with(|j| {
                j.state()
                    .instances
                    .values()
                    .filter(|i| i.process_id == "delivery-starter")
                    .count()
            })
            .await;
    }
    let buffered = node
        .engine_handle_for(1)
        .expect("replica of partition 1")
        .with(|j| j.state().buffered_messages.len())
        .await;
    DeliveryView {
        starts,
        deferred,
        records,
        buffered,
    }
}

/// Polls until every node of `alive` shows the publication delivered exactly
/// once: one message-start instance, one partition-0 record, the message
/// buffered once on the hash partition.
async fn await_delivered_once(alive: &[&ServerImpl]) {
    let want = DeliveryView {
        starts: 1,
        deferred: 0,
        records: 1,
        buffered: 1,
    };
    let mut views = Vec::new();
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        views.clear();
        for n in alive {
            views.push(delivery_view(n).await);
        }
        if views.iter().all(|v| *v == want) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("delivery views {views:?}, want {want:?} on every node");
}

/// Every replica of every partition holds identical message state after an
/// applied-index barrier, and no replica fail-stopped on a divergence.
async fn assert_replicas_identical(nodes: [&ServerImpl; 3]) {
    applied_barrier(&nodes).await;
    assert_no_divergence(&nodes, 3);
    for p in 0..3u64 {
        let view = |n: &ServerImpl| {
            let h = n.engine_handle_for(p).expect("replica engine exists");
            async move {
                h.with(|j| {
                    let s = j.state();
                    format!(
                        "{:?}|{:?}|{:?}|{:?}|{:?}|{:?}",
                        s.message_start_subscriptions,
                        s.suspended_process_definitions,
                        s.instances
                            .values()
                            .map(|i| (i.key, i.process_id.clone(), format!("{:?}", i.state)))
                            .collect::<Vec<_>>(),
                        s.delivered_messages,
                        s.buffered_messages.keys().collect::<Vec<_>>(),
                        s.message_subscriptions
                            .values()
                            .map(|m| (m.key, format!("{:?}", m.state)))
                            .collect::<Vec<_>>(),
                    )
                })
                .await
            }
        };
        let first = view(nodes[0]).await;
        for n in &nodes[1..] {
            assert_eq!(
                view(n).await,
                first,
                "node {} p{p} diverges from node 0",
                node_id(n)
            );
        }
    }
}

/// Every further retry, through every gateway, is ALREADY_EXISTS (never a
/// second delivery).
async fn assert_every_retry_already_exists(nodes: [&ServerImpl; 3], key: &str) {
    for n in nodes {
        let r = publish_until_settled(n, key).await;
        assert!(
            is_already_exists(&r),
            "retry through node {} must be ALREADY_EXISTS: {r:?}",
            node_id(n)
        );
    }
}

/// Applies the publication to the hash partition ALONE on its leader — the
/// gateway then crashes before it sends partition 0 its copy. The owed
/// dispatch survives only as replicated state (the buffered message).
async fn apply_hash_partition_only(hash_leader: &ServerImpl, key: &str) -> u64 {
    let local = hash_leader
        .correlate_message_local_tracked(
            MSG.into(),
            key.into(),
            std::collections::BTreeMap::new(),
            None,
            Some(vec![1]),
            None,
            None,
            &buffering(),
        )
        .await
        .expect("the hash partition applies");
    assert!(!local.failed, "hash partition apply failed");
    local.message_key.expect("the hash partition minted a key")
}

async fn boot(
    journal_root: Option<std::path::PathBuf>,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
    String,
) {
    let (n0, n1, n2, handles) = boot_rf3_intake_cluster_inner(
        false,
        false,
        None,
        None,
        vec![starter_process()],
        journal_root,
        Node2Binary::Current,
    )
    .await;
    let key = correlation_key();
    await_agreed_leaders(&[&n0, &n1, &n2]).await;
    applied_barrier(&[&n0, &n1, &n2]).await;
    for p in 0..3u64 {
        assert_eq!(leader_view(&n0, p), Some(p), "node {p} leads partition {p}");
    }
    (n0, n1, n2, handles, key)
}

/// Partition 0's leader (node 0) crashes while the fan-out through node 1
/// (the hash partition's leader) runs, with no wait for the re-election.
/// Whatever the first attempt answers, retrying the same `messageId` through
/// the surviving gateways delivers the owed partition-0 dispatch exactly
/// once; the crashed leader catches up identically when it returns, and every
/// later retry is ALREADY_EXISTS.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_partition_zero_leader_crash_mid_fanout_delivers_exactly_once() {
    let (n0, n1, n2, handles, key) = boot(None).await;
    let nodes = [&n0, &n1, &n2];

    let first = {
        let (publishing, crash) = tokio::join!(publish(&n1, &key), cut(nodes, 0));
        let () = crash;
        publishing
    };
    assert!(
        first.is_ok() || matches!(first, Err(CorrelateError::SubscriptionOpenPending)),
        "a crashed target is delivered or answers a retryable error: {first:?}"
    );
    await_agreed_leaders(&[&n1, &n2]).await;
    let retried = publish_until_settled(&n2, &key).await;
    assert!(
        retried.is_ok() || is_already_exists(&retried),
        "the retry completes or is already complete: {retried:?}"
    );
    await_delivered_once(&[&n1, &n2]).await;

    rejoin(nodes, 0).await;
    await_agreed_leaders(&nodes).await;
    await_delivered_once(&nodes).await;
    assert_every_retry_already_exists(nodes, &key).await;
    await_delivered_once(&nodes).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// The gateway crashes after the hash partition applied, before partition 0
/// was sent its copy, and partition 0's leader crashes too. A retry through a
/// gateway with no memory of the first attempt completes the owed delivery
/// under the ORIGINAL key on partition 0's new leader, exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_owed_dispatch_survives_gateway_and_leader_crash() {
    let (n0, n1, n2, handles, key) = boot(None).await;
    let nodes = [&n0, &n1, &n2];

    let original = apply_hash_partition_only(&n1, &key).await;
    // Nothing reached partition 0: the dispatch is owed.
    applied_barrier(&nodes).await;
    for n in nodes {
        let v = delivery_view(n).await;
        assert_eq!((v.starts, v.records), (0, 0), "node {}: {v:?}", node_id(n));
    }

    cut(nodes, 0).await;
    await_agreed_leaders(&[&n1, &n2]).await;
    assert_ne!(leader_view(&n2, 0), Some(0), "partition 0 re-elected");
    let retried = publish_until_settled(&n2, &key).await;
    let Ok((Some(message_key), _)) = retried else {
        panic!("the retry completes the owed delivery: {retried:?}");
    };
    assert_eq!(
        message_key, original,
        "the delivery reuses the original key"
    );
    await_delivered_once(&[&n1, &n2]).await;

    rejoin(nodes, 0).await;
    await_agreed_leaders(&nodes).await;
    await_delivered_once(&nodes).await;
    assert_every_retry_already_exists(nodes, &key).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// Leadership of partition `p` moves to node `to` (an up-to-date follower
/// calls an election), and every node agrees.
async fn transfer_leadership(nodes: [&ServerImpl; 3], p: u64, to: usize) {
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if nodes.iter().all(|n| leader_view(n, p) == Some(to as u64)) {
            return;
        }
        if leader_view(nodes[to], p) != Some(to as u64)
            && let Some(part) = nodes[to].raft_registry().get(p)
        {
            part.raft.trigger().elect().await.ok();
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("node {to} never became the agreed leader of partition {p}");
}

/// Graceful leadership transfer: an owed partition-0 dispatch is completed on
/// partition 0's NEW leader, and after both target partitions move again the
/// record (replicated state, not leader memory) still rejects re-delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_delivery_record_holds_across_leadership_transfer() {
    let (n0, n1, n2, handles, key) = boot(None).await;
    let nodes = [&n0, &n1, &n2];

    let original = apply_hash_partition_only(&n1, &key).await;
    applied_barrier(&nodes).await;

    transfer_leadership(nodes, 0, 2).await;
    let retried = publish_until_settled(&n0, &key).await;
    let Ok((Some(message_key), _)) = retried else {
        panic!("the retry completes the owed delivery: {retried:?}");
    };
    assert_eq!(
        message_key, original,
        "the delivery reuses the original key"
    );
    await_delivered_once(&nodes).await;

    // Both target partitions move to leaders that never served the publish.
    transfer_leadership(nodes, 0, 1).await;
    transfer_leadership(nodes, 1, 0).await;
    await_agreed_leaders(&nodes).await;
    assert_every_retry_already_exists(nodes, &key).await;
    await_delivered_once(&nodes).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// #2229: deployments are commands in partition 0's Raft log, so every
/// replica of partition 0 holds the deployment's message-start subscription.
/// After partition 0's leadership moves off the node the deploy ran on, a
/// message-start delivery starts EXACTLY one instance — on every replica,
/// not only on the original deployer — and the replicas stay identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_message_start_after_partition_zero_leader_change_starts_once() {
    let (n0, n1, n2, handles, key) = boot(None).await;
    let nodes = [&n0, &n1, &n2];

    for n in nodes {
        let subscribed = n
            .engine_handle_for(0)
            .expect("replica of partition 0")
            .with(|j| j.state().message_start_subscriptions.contains_key(MSG))
            .await;
        assert!(
            subscribed,
            "node {} folds the message-start subscription from the log",
            node_id(n)
        );
    }

    transfer_leadership(nodes, 0, 2).await;
    await_agreed_leaders(&nodes).await;
    let published = publish_until_settled(&n1, &key).await;
    assert!(
        published.is_ok(),
        "the publication is delivered: {published:?}"
    );
    await_delivered_once(&nodes).await;
    assert_replicas_identical(nodes).await;

    shutdown(nodes, handles).await;
}

/// #2224: a definition suspension is a command in partition 0's Raft log.
/// After partition 0's leadership moves, a suspend and a resume issued
/// through a node that does NOT lead partition 0 are forwarded to the new
/// owner (`deploy_target_node`), and every replica of partition 0 folds the
/// same suspended flag.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_definition_suspension_after_partition_zero_leader_change_replicates() {
    let (n0, n1, n2, handles, _key) = boot(None).await;
    let nodes = [&n0, &n1, &n2];

    transfer_leadership(nodes, 0, 2).await;
    await_agreed_leaders(&nodes).await;
    let selection = || nano_falcon_protocol::DefinitionSelection::Id {
        process_definition_id: "delivery-starter".into(),
        version: None,
        tenant_id: None,
    };
    let suspended_on = |n: &ServerImpl| {
        let h = n.engine_handle_for(0).expect("replica of partition 0");
        async move {
            h.with(|j| j.state().suspended_process_definitions.clone())
                .await
        }
    };

    for (suspend, gateway) in [(true, &n1), (false, &n0)] {
        let mut outcome = None;
        for _ in 0..RETRY_ROUNDS {
            match gateway
                .apply_definition_suspension(selection(), suspend)
                .await
            {
                Err((503, _)) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
                other => {
                    outcome = Some(other);
                    break;
                }
            }
        }
        let outcomes = outcome
            .expect("the suspension settles")
            .expect("the forwarded suspension applies");
        assert_eq!(outcomes.len(), 1, "{outcomes:?}");
        assert!(outcomes[0].changed, "{outcomes:?}");
        let def_key = outcomes[0].process_definition_key;
        applied_barrier(&nodes).await;
        for n in nodes {
            assert_eq!(
                suspended_on(n).await.contains(&def_key),
                suspend,
                "node {} folds suspended={suspend} from partition 0's log",
                node_id(n)
            );
        }
        assert_replicas_identical(nodes).await;
    }

    shutdown(nodes, handles).await;
}

/// Restart: the whole cluster stops after an owed dispatch was completed.
/// Partition 0's leader journaled `MessageDeliveryRecorded` durably, so the
/// engine it recovers from disk still holds the record and rejects a
/// re-delivery of the same publication as ALREADY_EXISTS (and the hash
/// partition's recovered engine still dedups the `messageId`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_delivery_record_survives_a_restart_from_the_durable_journal() {
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-2224-restart-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    struct DirGuard(std::path::PathBuf);
    impl Drop for DirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _guard = DirGuard(root.clone());
    let (n0, n1, n2, handles, key) = boot(Some(root.clone())).await;
    let nodes = [&n0, &n1, &n2];

    let original = apply_hash_partition_only(&n1, &key).await;
    let retried = publish_until_settled(&n2, &key).await;
    assert!(
        matches!(retried, Ok((Some(k), _)) if k == original),
        "the retry completes the owed delivery under the original key: {retried:?}"
    );
    await_delivered_once(&nodes).await;
    applied_barrier(&nodes).await;
    shutdown(nodes, handles).await;
    drop((n0, n1, n2));

    // "Restart" each target partition's leader from its durable journal.
    let recover = |node: u32, p: u64| {
        let dir = root.join(format!("node{node}"));
        let varstore = Arc::new(varstore::VarStore::open(None).expect("varstore"));
        let (_writer, recovery) = SharedWriter::open_segmented(&dir, &[p], 4, Some(&varstore))
            .expect("reopen the segmented journal");
        let mut engine = recovery
            .engines
            .into_iter()
            .find_map(|(q, e)| (q == p).then_some(e))
            .expect("the partition recovers from disk");
        engine.set_num_partitions(3);
        engine
    };
    let redeliver = || Command::CorrelateMessage {
        synchronous_correlation: false,
        message_name: MSG.into(),
        correlation_key: key.clone(),
        variables: std::collections::BTreeMap::new(),
        business_id: None,
        message_key: Some(original),
        time_to_live: Some(TTL_MS),
        message_id: Some(MESSAGE_ID.into()),
        deadline: None,
    };
    let mut p0 = recover(0, 0);
    assert!(
        p0.state().delivered_messages.contains_key(&original),
        "partition 0 recovers its delivery record"
    );
    let err = p0
        .apply_command_at(redeliver(), now_millis())
        .expect_err("a re-delivery after restart is rejected");
    assert!(
        matches!(err, EngineError::MessageAlreadyExists { message_key, .. } if message_key == original),
        "{err:?}"
    );
    let mut p1 = recover(1, 1);
    let mut retry = redeliver();
    if let Command::CorrelateMessage { message_key, .. } = &mut retry {
        *message_key = None;
    }
    let err = p1
        .apply_command_at(retry, now_millis())
        .expect_err("the hash partition still dedups the messageId");
    assert!(
        matches!(err, EngineError::MessageAlreadyExists { message_key, .. } if message_key == original),
        "{err:?}"
    );
}
