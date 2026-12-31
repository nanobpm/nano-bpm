//! All-owners instance fact collection (#3282): statistics endpoints and
//! filter-based batch selections answer the same from every gateway, and fail
//! closed when an owner cannot answer.

use super::*;
use crate::instance_collection::{
    ElementFact, ElementSlot, InstanceFact, InstanceFactQuery, SelectedInstanceFact,
    WireHierarchyPolicy, WireStatePolicy, union_facts,
};
use crate::subscription_placement_tests::{MESSAGE_CATCH_BPMN, two_node_cluster};

fn selected(key: u64, parent_key: Option<u64>) -> SelectedInstanceFact {
    SelectedInstanceFact {
        key,
        ancestor_keys: parent_key.into_iter().collect(),
        active_incident_keys: Vec::new(),
    }
}

/// Owners' answers union by fact key — a row two owners report counts once —
/// in key order, whatever order the owners answered in.
#[test]
fn union_dedupes_by_key_in_key_order() {
    let a = vec![selected(3, None), selected(1, None)];
    let b = vec![selected(2, None), selected(3, None)];
    let keys: Vec<u64> = union_facts(vec![b.clone(), a.clone()])
        .into_iter()
        .map(|f| f.key)
        .collect();
    assert_eq!(keys, vec![1, 2, 3]);
    assert_eq!(union_facts(vec![a, b]).len(), 3);
}

/// Element statistics over facts count each slot per element.
#[test]
fn element_statistics_from_facts_counts_each_slot() {
    let fact = |k: u64, id: &str, slot| ElementFact {
        element_instance_key: k,
        element_id: id.to_string(),
        slot,
    };
    let stats = instance_collection::element_statistics_from_facts(&[
        fact(1, "a", ElementSlot::Active),
        fact(2, "a", ElementSlot::Incidents),
        fact(3, "a", ElementSlot::Completed),
        fact(4, "b", ElementSlot::Canceled),
    ]);
    assert_eq!(stats.len(), 2);
    assert_eq!(
        (
            stats[0].active,
            stats[0].canceled,
            stats[0].incidents,
            stats[0].completed
        ),
        (1, 0, 1, 1)
    );
    assert_eq!(stats[1].element_id, "b");
    assert_eq!(stats[1].canceled, 1);
}

/// The query's wire shape is stable and every state / hierarchy policy
/// round-trips (the conversions are exhaustive both ways).
#[test]
fn query_wire_shape_round_trips_every_policy() {
    use nanobpmn_search::process_instance::{
        BatchHierarchyPolicy as H, ProcessInstanceStatePolicy as P,
    };
    assert_eq!(
        serde_json::to_value(InstanceFactQuery::ActiveInstances).unwrap(),
        serde_json::json!({"kind": "activeInstances"})
    );
    let q = InstanceFactQuery::BatchSelection {
        filter: serde_json::json!({}),
        state: WireStatePolicy::EndedOnly,
        hierarchy: WireHierarchyPolicy::RootOnly,
        with_incidents: false,
    };
    let wire = serde_json::to_value(&q).unwrap();
    assert_eq!(
        wire,
        serde_json::json!({"kind": "batchSelection", "filter": {}, "state": "endedOnly", "hierarchy": "rootOnly"})
    );
    assert_eq!(
        serde_json::from_value::<InstanceFactQuery>(wire).unwrap(),
        q
    );
    for p in [
        P::HonourFilter,
        P::ActiveOnly,
        P::LiveOnly,
        P::SuspendedOnly,
        P::ActiveHonourFilter,
        P::EndedOnly,
        P::RunningHonourFilter,
    ] {
        assert_eq!(P::from(WireStatePolicy::from(p)), p);
    }
    for h in [H::HonourFilters, H::RootOnly] {
        assert_eq!(H::from(WireHierarchyPolicy::from(h)), h);
    }
}

/// A selected descendant is dropped when its ancestor is selected on another
/// owner: the owners' reported parents bridge the gap the local store cannot.
#[test]
fn deletion_dedupe_uses_owner_reported_parents() {
    let facts = vec![
        selected(1, None),
        selected(2, Some(1)),
        selected(3, Some(9)),
    ];
    let kept = instance_collection::dedupe_selected_facts(&facts, |_| None);
    assert_eq!(kept, vec![1, 3]);
}

/// Root and grandchild selected, intermediate child NOT selected (so no owner
/// reports it): the grandchild's reported full ancestry still connects it to
/// the selected root at a gateway that holds neither, so it is dropped rather
/// than left as a redundant item that 404s after the root's deletion.
#[test]
fn deletion_dedupe_bridges_unselected_intermediate_ancestor() {
    let mut grandchild = selected(3, None);
    grandchild.ancestor_keys = vec![2, 1];
    let facts = vec![selected(1, None), grandchild];
    let kept = instance_collection::dedupe_selected_facts(&facts, |_| None);
    assert_eq!(kept, vec![1]);
}

/// Deploys the message-catch process and creates `n` parked instances through
/// `gateway`, waiting until both nodes together project all of them as ACTIVE.
async fn parked_instances(
    gateway: &ServerImpl,
    other: &ServerImpl,
    n: usize,
) -> std::collections::BTreeSet<u64> {
    gateway
        .deploy_centralized(
            vec![("await-payment.bpmn".into(), MESSAGE_CATCH_BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
    let mut keys = std::collections::BTreeSet::new();
    for i in 0..n {
        let body: models::ProcessInstanceCreationInstruction =
            serde_json::from_value(serde_json::json!({"processDefinitionId": "await-payment",
                               "variables": {"orderId": format!("o-{i}")}}))
            .expect("valid creation instruction");
        match gateway.create_process_instance_impl(&body).await {
            Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(r)) => {
                keys.insert(r.process_instance_key.0.parse::<u64>().expect("key"));
            }
            other => panic!("expected 200 create, got {other:?}"),
        }
    }
    let active_on = |node: &ServerImpl| {
        node.store
            .process_instances()
            .into_iter()
            .filter(|i| i.state == ProcessInstanceState::Active && keys.contains(&i.key))
            .count()
    };
    for _ in 0..1000 {
        if active_on(gateway) + active_on(other) == n {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        active_on(gateway) + active_on(other),
        n,
        "every instance projects"
    );
    assert!(
        active_on(gateway) > 0 && active_on(other) > 0,
        "precondition: instances live on both owners"
    );
    keys
}

/// #3282: the definition instance statistics and every batch selection see
/// every owner's instances, whichever gateway receives the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_and_batch_selection_span_every_owner() {
    use apis::process_definition::GetProcessDefinitionInstanceStatisticsResponse as Resp;
    let (n0, n1) = two_node_cluster().await;
    let keys = parked_instances(&n0, &n1, 8).await;
    for gateway in [&n0, &n1] {
        let Resp::Status200_TheProcessDefinitionInstanceStatisticResult(r) = gateway
            .get_process_definition_instance_statistics_impl(&None)
            .await
            .unwrap()
        else {
            panic!("expected 200");
        };
        let total: i64 = r
            .items
            .iter()
            .map(|i| {
                i.active_instances_without_incident_count + i.active_instances_with_incident_count
            })
            .sum();
        assert_eq!(total, keys.len() as i64, "every owner's instances count");

        let facts: Vec<InstanceFact> = gateway
            .cluster_instance_facts(InstanceFactQuery::ActiveInstances)
            .await
            .expect("collection");
        assert_eq!(
            facts
                .iter()
                .map(|f| f.key)
                .collect::<std::collections::BTreeSet<_>>(),
            keys
        );

        let selection = gateway
            .cluster_batch_selection_keys(
                &models::ProcessInstanceFilter::new(),
                nanobpmn_search::process_instance::ProcessInstanceStatePolicy::LiveOnly,
                nanobpmn_search::process_instance::BatchHierarchyPolicy::RootOnly,
            )
            .await
            .expect("selection");
        assert_eq!(
            selection
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>(),
            keys,
            "the batch selects every owner's instances"
        );
    }
}

/// #3282: a peer that cannot answer the collection (an older binary during a
/// rolling upgrade) fails statistics and batch selection closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn collection_rejects_an_older_peer() {
    use apis::process_definition::GetProcessDefinitionInstanceStatisticsResponse as Resp;
    let (n0, n1) = two_node_cluster().await;
    n1.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .push(nano_falcon_protocol::cluster_join::FEATURE_CLUSTER_INSTANCE_COLLECTION);
    let err = n0
        .cluster_instance_facts::<InstanceFact>(InstanceFactQuery::ActiveInstances)
        .await
        .expect_err("an older peer must fail the collection");
    assert_eq!(err.0, 503, "{err:?}");
    assert!(matches!(
        n0.get_process_definition_instance_statistics_impl(&None)
            .await
            .unwrap(),
        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
    ));
}

/// #3282: an unreachable peer, or a lagging local owner, fails the collection
/// closed instead of returning a partial answer.
#[tokio::test]
async fn collection_fails_closed() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    let server = build_server_in_memory(journals, topology);
    let err = server
        .cluster_instance_facts::<InstanceFact>(InstanceFactQuery::ActiveIncidentErrors)
        .await
        .expect_err("an unreachable peer must fail the collection");
    assert_eq!(err.0, 503, "{err:?}");
    let err = server
        .local_instance_facts_with(&InstanceFactQuery::ActiveInstances, async {
            Err((503, "partition 0 lags its leader".to_string()))
        })
        .await
        .expect_err("a lagging owner must fail the listing");
    assert_eq!(err.0, 503, "{err:?}");
}

/// The memoised ancestry walk resolves each parent link at most once across
/// a whole selection (a deep chain is linear, not quadratic), uses the
/// enumerated candidates' links without any lookup, and still yields the
/// full chain for every selected instance.
#[test]
fn deletion_ancestry_is_memoised_and_full() {
    use std::collections::HashMap;
    // Chain 1 <- 2 <- ... <- 50; 1..=25 enumerated, 26..=50 archive-only.
    let mut known: HashMap<u64, Option<u64>> = HashMap::new();
    known.insert(1, None);
    for k in 2..=25u64 {
        known.insert(k, Some(k - 1));
    }
    let mut chains = HashMap::new();
    let mut lookups = 0usize;
    for key in (1..=50u64).rev().chain(1..=50u64) {
        let chain =
            crate::instance_collection::deletion_ancestry_with(key, &mut known, &mut chains, |k| {
                lookups += 1;
                if k > 25 { Some(k - 1) } else { None }
            });
        assert_eq!(chain, (1..key).rev().collect::<Vec<u64>>(), "key {key}");
    }
    assert_eq!(lookups, 25, "each archive-only link looked up exactly once");
}

/// A parent cycle terminates and never reports the instance as its own ancestor.
#[test]
fn deletion_ancestry_is_cycle_safe() {
    use std::collections::HashMap;
    let mut known: HashMap<u64, Option<u64>> = [(1, Some(2)), (2, Some(3)), (3, Some(1))]
        .into_iter()
        .collect();
    let mut chains = HashMap::new();
    for key in [1u64, 2, 3] {
        let chain = crate::instance_collection::deletion_ancestry_with(
            key,
            &mut known,
            &mut chains,
            |_| None,
        );
        assert!(!chain.contains(&key));
        assert_eq!(chain.len(), 2);
    }
}

/// A deep hierarchy selected in ascending key order (root first) reuses
/// every memoised suffix; full ancestry must still come back for each key.
#[test]
fn deletion_ancestry_deep_chain_ascending_is_full() {
    use std::collections::HashMap;
    const N: u64 = 2048;
    let mut known: HashMap<u64, Option<u64>> = (1..=N)
        .map(|k| (k, if k == 1 { None } else { Some(k - 1) }))
        .collect();
    let mut chains = HashMap::new();
    for key in 1..=N {
        let chain = crate::instance_collection::deletion_ancestry_with(
            key,
            &mut known,
            &mut chains,
            |_| None,
        );
        assert_eq!(chain.len() as u64, key - 1);
        assert_eq!(
            chain.first().copied(),
            key.checked_sub(1).filter(|p| *p > 0)
        );
    }
}

/// #3434: the definition statistics resolve process names and
/// `hasMultipleVersions` from the replicated deployment state, so every
/// gateway answers the same metadata — even one whose read model has not
/// projected the deployment.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_metadata_is_cluster_wide() {
    use apis::process_definition::{
        GetProcessDefinitionInstanceStatisticsResponse as Resp,
        GetProcessDefinitionInstanceVersionStatisticsResponse as VResp,
    };
    let (n0, n1) = two_node_cluster().await;
    let keys = parked_instances(&n0, &n1, 4).await;
    // Withhold the v2 deployment from n1's read model: every n1 exporter is
    // re-wired to a channel that is dropped, as a gateway that has not
    // projected the deployment would be.
    let mut originals = Vec::new();
    for handle in n1.engine.all() {
        let (held_tx, held_rx) = std::sync::mpsc::channel::<ExportBatch>();
        let original = handle
            .with(move |journal: &mut Journal| {
                let original = journal.exporter_sender().expect("an exporter is wired");
                journal.set_exporter(held_tx, Arc::new(AtomicU64::new(0)));
                original
            })
            .await;
        originals.push((handle.clone(), held_rx, original));
    }
    n0.deploy_centralized(
        vec![(
            "await-payment.bpmn".into(),
            MESSAGE_CATCH_BPMN.replace(
                r#"<bpmn:process id="await-payment">"#,
                r#"<bpmn:process id="await-payment" name="Await payment">"#,
            ),
        )],
        "<default>".into(),
    )
    .await
    .expect("deploy v2");
    for (handle, held, (tx, queued)) in originals {
        handle
            .with(move |journal: &mut Journal| {
                drop(held);
                journal.set_exporter(tx, queued);
            })
            .await;
    }
    assert!(
        n1.store
            .process_definitions()
            .iter()
            .all(|d| d.process_id != "await-payment" || d.version == 1),
        "precondition: n1's read model has not projected v2"
    );
    // A v2 instance with no `orderId` raises an incident (the message
    // correlation key cannot be resolved), so both the v2 version-statistics
    // row and the incidents-by-definition row exist on every gateway.
    let body: models::ProcessInstanceCreationInstruction =
        serde_json::from_value(serde_json::json!({"processDefinitionId": "await-payment"}))
            .expect("valid creation instruction");
    let v2_instance = match n0.create_process_instance_impl(&body).await {
        Ok(apis::process_instance::CreateProcessInstanceResponse::Status200_TheProcessInstanceWasCreated(r)) => {
            r.process_instance_key.0.parse::<u64>().expect("key")
        }
        other => panic!("expected 200 create, got {other:?}"),
    };
    let mut incident_message = None;
    for _ in 0..1000 {
        if let Ok(errors) = n0.active_incident_errors().await
            && let Some(e) = errors.iter().find(|e| e.instance.key == v2_instance)
        {
            incident_message = Some(e.message.clone());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let incident_message = incident_message.expect("the v2 instance raised an incident");
    for gateway in [&n0, &n1] {
        let Resp::Status200_TheProcessDefinitionInstanceStatisticResult(r) = gateway
            .get_process_definition_instance_statistics_impl(&None)
            .await
            .unwrap()
        else {
            panic!("expected 200");
        };
        assert_eq!(r.items.len(), 1);
        let item = &r.items[0];
        assert!(item.has_multiple_versions, "{item:?}");
        assert_eq!(
            item.latest_process_definition_name,
            types::Nullable::Present("Await payment".to_string())
        );
        let body: models::ProcessDefinitionInstanceVersionStatisticsQuery = serde_json::from_value(
            serde_json::json!({"filter": {"processDefinitionId": "await-payment"}}),
        )
        .expect("valid query");
        let VResp::Status200_TheProcessDefinitionInstanceVersionStatisticResult(v) = gateway
            .get_process_definition_instance_version_statistics_impl(&body)
            .await
            .unwrap()
        else {
            panic!("expected 200");
        };
        let total: i64 = v
            .items
            .iter()
            .map(|i| {
                i.active_instances_with_incident_count + i.active_instances_without_incident_count
            })
            .sum();
        assert_eq!(total, keys.len() as i64 + 1);
        let names: Vec<_> = v
            .items
            .iter()
            .map(|i| {
                (
                    i.process_definition_version,
                    i.process_definition_name.clone(),
                )
            })
            .collect();
        assert_eq!(
            names,
            vec![
                (1, types::Nullable::Null),
                (2, types::Nullable::Present("Await payment".to_string())),
            ],
            "version names on a gateway"
        );
        let body: models::IncidentProcessInstanceStatisticsByDefinitionQuery =
            serde_json::from_value(serde_json::json!({
                "filter": {"errorHashCode": crate::rest::java_string_hash(&incident_message)}
            }))
            .expect("valid query");
        let apis::incident::GetProcessInstanceStatisticsByDefinitionResponse::Status200_TheProcessInstanceIncidentStatisticsGroupedByProcessDefinitionAreSuccessfullyReturned(r) = gateway
            .get_process_instance_statistics_by_definition_impl(&body)
            .await
            .unwrap()
        else {
            panic!("expected 200");
        };
        assert_eq!(r.items.len(), 1, "{:?}", r.items);
        assert_eq!(r.items[0].process_definition_version, 2);
        assert_eq!(r.items[0].process_definition_name, "Await payment");
        assert_eq!(r.items[0].active_instances_with_error_count, 1);
    }
}

/// #3626: a live partition actor stalled on journal I/O must not hang the
/// statistics endpoints. Every actor-backed read is bounded by the statistics
/// deadline, whose expiry answers the structured statistics-unavailable 500.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_fail_closed_when_a_partition_actor_stalls() {
    use apis::incident::GetProcessInstanceStatisticsByDefinitionResponse as ByDefinition;
    use apis::process_definition::GetProcessDefinitionInstanceStatisticsResponse as Resp;
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    server
        .statistics_read_timeout_ms
        .store(200, Ordering::Relaxed);
    // Park one live partition actor (alive, but never answers) until released.
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    server.engine.all()[0].spawn_job(move |_journal| {
        let _ = release_rx.recv();
    });
    let started = std::time::Instant::now();
    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        server.get_process_definition_instance_statistics_impl(&None),
    )
    .await
    .expect("the statistics request must not hang on a stalled actor")
    .unwrap();
    let Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem) = answered else {
        panic!("expected the structured statistics-unavailable 500");
    };
    assert_eq!(problem.title, "Statistics unavailable");
    assert!(
        problem.detail.contains("did not answer within"),
        "{problem:?}"
    );
    let by_definition = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        server.get_process_instance_statistics_by_definition_impl(
            &models::IncidentProcessInstanceStatisticsByDefinitionQuery::new(
                models::IncidentProcessInstanceStatisticsByDefinitionFilter::new(0),
            ),
        ),
    )
    .await
    .expect("the incident statistics request must not hang on a stalled actor")
    .unwrap();
    assert!(matches!(
        by_definition,
        ByDefinition::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
    ));
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    release_tx.send(()).expect("release the parked actor");
}

/// #3626 review: in a cluster the statistics endpoints wait on the
/// fact collection (the owned-partition Raft fence, then every peer), not only
/// on the definition catalogue. A stalled wait there must also answer the
/// structured statistics-unavailable 500 within the deadline; this fails (by
/// hanging) if the fact-collection deadline wrapper is removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statistics_fail_closed_when_clustered_fact_collection_stalls() {
    use apis::process_definition::GetProcessDefinitionInstanceStatisticsResponse as Resp;
    let (n0, _n1) = two_node_cluster().await;
    n0.statistics_read_timeout_ms.store(200, Ordering::Relaxed);
    n0.owned_partitions_raft_fence_stall
        .store(true, Ordering::SeqCst);
    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        n0.get_process_definition_instance_statistics_impl(&None),
    )
    .await
    .expect("the statistics request must not hang on a stalled fact collection")
    .unwrap();
    let Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem) = answered else {
        panic!("expected the structured statistics-unavailable 500");
    };
    assert_eq!(problem.title, "Statistics unavailable");
    assert!(
        problem
            .detail
            .contains("instance fact collection did not complete within"),
        "{problem:?}"
    );
}

/// #3479 review: a peer's `deleteHistory` listing waits on its owned-partition
/// Raft fence, which may probe a Raft leader over the very link that asked
/// (a forwarded deletion's preflight). The listing handler must therefore not
/// block that connection's reader: while one listing is parked behind a
/// stalled fence, a `ConfirmLeaderQuorum` probe on the same link is still
/// answered. This hangs (times out) if the handler is served inline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_listing_does_not_block_the_peer_reader() {
    let (n0, n1) = two_node_cluster().await;
    n1.owned_partitions_raft_fence_stall
        .store(true, Ordering::SeqCst);
    let link = n0.peers.link(1).await.expect("link to node 1");
    let parked = {
        let link = link.clone();
        tokio::spawn(async move {
            link.list_definition_instances(vec![1], false, false, true, None)
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        link.confirm_leader_quorum(0, std::time::Duration::from_millis(200)),
    )
    .await
    .expect("the probe must be served while the listing is parked")
    .expect("the probe is answered");
    parked.abort();
}

/// #3479 review: every peer handler that awaits the owned-partition Raft
/// fence (instance-fact collection and both decision-history listings) must
/// leave the connection's reader free, or reciprocal collections after a
/// leadership transfer park each leader probe behind the other's
/// collection. With all three parked behind a stalled fence on one link, a
/// `ConfirmLeaderQuorum` probe on that link is still answered. This times
/// out if any of them is served inline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fence_using_collections_do_not_block_the_peer_reader() {
    let (n0, n1) = two_node_cluster().await;
    n1.owned_partitions_raft_fence_stall
        .store(true, Ordering::SeqCst);
    let link = n0.peers.link(1).await.expect("link to node 1");
    let parked = [
        {
            let link = link.clone();
            tokio::spawn(async move {
                let _ = link
                    .collect_instance_facts(serde_json::json!({ "kind": "activeInstances" }), None)
                    .await;
            })
        },
        {
            let link = link.clone();
            tokio::spawn(async move {
                let _ = link.list_decision_requirements_evaluations(11, None).await;
            })
        },
        {
            let link = link.clone();
            tokio::spawn(async move {
                let _ = link
                    .list_decision_evaluations(
                        serde_json::json!({ "decisionDefinitionId": "d" }),
                        None,
                    )
                    .await;
            })
        },
    ];
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        link.confirm_leader_quorum(0, std::time::Duration::from_millis(200)),
    )
    .await
    .expect("the probe must be served while the collections are parked")
    .expect("the probe is answered");
    for p in parked {
        p.abort();
    }
}

/// #4308: the keyed definition-instance listing (definition + state index)
/// returns exactly every owner's instances of the definition in the asked
/// state, and nothing for another state or an unknown definition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn definition_instance_keys_are_keyed_by_definition_and_state() {
    let (n0, n1) = two_node_cluster().await;
    let keys = parked_instances(&n0, &n1, 6).await;
    let def_key: u64 = n0
        .store
        .process_instances_matching(&readstore::RowPushdown {
            keys: Some(keys.iter().copied().collect()),
            ..readstore::RowPushdown::default()
        })
        .into_iter()
        .chain(
            n1.store
                .process_instances_matching(&readstore::RowPushdown {
                    keys: Some(keys.iter().copied().collect()),
                    ..readstore::RowPushdown::default()
                }),
        )
        .next()
        .expect("an instance row")
        .process_definition_key
        .parse()
        .expect("numeric definition key");
    let mut listed = std::collections::BTreeSet::new();
    for node in [&n0, &n1] {
        listed.extend(
            node.local_definition_instance_keys_blocking(
                vec![def_key, def_key],
                ProcessInstanceState::Active,
            )
            .await
            .expect("listing"),
        );
        assert!(
            node.local_definition_instance_keys(&[def_key], ProcessInstanceState::Suspended)
                .is_empty(),
            "no suspended instance"
        );
        assert!(
            node.local_definition_instance_keys(&[def_key + 1], ProcessInstanceState::Active)
                .is_empty(),
            "another definition lists nothing"
        );
    }
    assert_eq!(listed, keys);
}
