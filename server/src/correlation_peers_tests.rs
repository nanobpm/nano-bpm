//! #5302: correlations whose instance another node owns, in the default
//! `owner` mode.

use nanobpmn_engine_core::{compose_key, partition_of, subscription_partition};

use super::*;
use crate::subscription_placement_tests::n_node_cluster;

/// Waits for message `m` under `key`, then for a job.
fn catching(id: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="d" targetNamespace="t">
  <bpmn:message id="msg" name="m"><bpmn:extensionElements><zeebe:subscription correlationKey="=key" /></bpmn:extensionElements></bpmn:message>
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:intermediateCatchEvent id="await"><bpmn:messageEventDefinition messageRef="msg" /></bpmn:intermediateCatchEvent>
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="corr-peers" /></bpmn:extensionElements></bpmn:serviceTask>
    <bpmn:endEvent id="e" />
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="await" />
    <bpmn:sequenceFlow id="f2" sourceRef="await" targetRef="work" />
    <bpmn:sequenceFlow id="f3" sourceRef="work" targetRef="e" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg"><bpmndi:BPMNPlane id="pl" bpmnElement="{id}">
    <bpmndi:BPMNShape id="s_di" bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="await_di" bpmnElement="await"><dc:Bounds x="200" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="work_di" bpmnElement="work"><dc:Bounds x="300" y="78" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="e_di" bpmnElement="e"><dc:Bounds x="460" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="200" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="236" y="118" /><di:waypoint x="300" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="f3_di" bpmnElement="f3"><di:waypoint x="400" y="118" /><di:waypoint x="460" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

async fn eventually(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    for _ in 0..600 {
        if holds().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("{what}");
}

/// The instances of the rows `user` sees in the correlated search on `s`,
/// checked against its total.
async fn seen_by(s: &ServerImpl, user: &str) -> Vec<u64> {
    use apis::message_subscription::SearchCorrelatedMessageSubscriptionsResponse as Resp;
    let r = caller_scope::scope(Some(CallerClaims::user(user)), async {
        ok!(
            s.search_correlated_message_subscriptions_impl(&None),
            Resp::Status200_TheCorrelatedMessageSubscriptionsSearchResult
        )
    })
    .await;
    total(&r);
    field_values(&r, "processInstanceKey")
        .iter()
        .map(|k| k.parse().expect("a key"))
        .collect()
}

/// The instances of the correlated subscriptions `user` sees in the search over
/// message subscriptions on `s`.
async fn settled_for(s: &ServerImpl, user: &str) -> Vec<u64> {
    use apis::message_subscription::SearchMessageSubscriptionsResponse as Resp;
    let r = caller_scope::scope(Some(CallerClaims::user(user)), async {
        ok!(
            s.search_message_subscriptions_impl(&None),
            Resp::Status200_TheMessageSubscriptionSearchResult
        )
    })
    .await;
    total(&r);
    field_values(&r, "processInstanceKey")
        .iter()
        .map(|k| k.parse().expect("a key"))
        .collect()
}

/// The process each correlation in `s`'s own stores is recorded under, by
/// instance.
fn recorded(s: &ServerImpl) -> std::collections::BTreeMap<u64, Option<String>> {
    s.store
        .shards()
        .iter()
        .flat_map(|(_, shard)| shard.correlated_message_subscriptions())
        .map(|r| (r.instance_key, r.definition.map(|d| d.process_id)))
        .collect()
}

/// Two instances consume, under `pa`, a message that node 0 holds, and then
/// migrate to `pb`. Their partitions belong to nodes 1 and 2, and node 1 runs a
/// release that cannot answer. A reader of `pa` sees and counts the row node 2
/// answers for, and the other one after node 1 is upgraded. A reader of `pb`,
/// which both instances run now, never sees either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlation_gets_its_process_from_the_node_that_owns_the_instance() {
    let nodes = n_node_cluster(3).await;
    let n0 = &nodes[0];
    let withheld = &nodes[1].withheld_cluster_features;
    *withheld.write().expect("the lock") =
        vec![nano_falcon_protocol::cluster_join::FEATURE_CORRELATION_DEFINITIONS];
    n0.deploy_centralized(
        ["pa", "pb"]
            .map(|id| (format!("{id}.bpmn"), catching(id)))
            .to_vec(),
        "<default>".into(),
    )
    .await
    .expect("deploys");

    let mut keys = (0..).map(|i| format!("corr-peers-{i}")).filter(|k| {
        let partition = subscription_partition(k, 4);
        n0.engine.topology().is_local(partition)
    });
    let mut instances = Vec::new();
    for owner in &nodes[1..] {
        let (instance, key) = loop {
            let key = keys.next().expect("a key");
            let variables = [("key".to_string(), Value::Str(key.clone()))].into();
            let (instance, _) = owner
                .create_for_stream(Some("pa".into()), None, variables)
                .await
                .expect("starts");
            if owner.engine.topology().is_local(partition_of(instance)) {
                break (instance, key);
            }
        };
        let mut message = models::MessagePublicationRequest::new("m".to_string());
        message.correlation_key = Some(key);
        message.time_to_live = Some(60_000);
        let published = n0.publish_message_impl(&message).await;
        assert!(
            matches!(
                published,
                Ok(apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_))
            ),
            "{published:?}"
        );
        eventually("the message is consumed", async || {
            recorded(n0).contains_key(&instance)
                && owner
                    .store
                    .element_instances_of_instance(instance)
                    .iter()
                    .any(|e| e.element_id == "work")
        })
        .await;
        let target = (owner.store.process_definitions().into_iter())
            .find(|d| d.process_id == "pb")
            .expect("deployed here too")
            .key;
        let moved = owner
            .migrate_instance_core(instance, target, vec![("work".into(), "work".into())])
            .await;
        assert!(matches!(moved, MigrateInstanceOutcome::Migrated));
        eventually("the migration projects", async || {
            let row = owner.store.process_instance(instance);
            row.is_some_and(|i| i.process_definition_id == "pb")
        })
        .await;
        instances.push(instance);
    }
    let f = limited_to_pa(n0.clone()).await;
    f.server
        .apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "bob".into(),
            resource_type: AuthorizationResourceType::ProcessDefinition,
            resource: ResourceMatcher::Id("pb".into()),
            permissions: [PermissionType::ReadProcessInstance].into(),
        }))
        .await
        .expect("grants");

    eventually("node 2 answers", async || {
        seen_by(n0, "alice").await == [instances[1]]
    })
    .await;
    assert_eq!(recorded(n0)[&instances[0]], None, "node 1 cannot answer");
    assert_eq!(seen_by(n0, "bob").await, [0; 0]);
    assert_eq!(settled_for(n0, "alice").await, [instances[1]]);
    assert_eq!(settled_for(n0, "bob").await, [0; 0]);

    // The upgrade, which ends the link.
    withheld.write().expect("the lock").clear();
    n0.peers.fail_node(1).await;
    n0.peers.heal_node(1).await;
    eventually("node 1 answers", async || {
        seen_by(n0, "alice").await.len() == 2
    })
    .await;
    assert_eq!(seen_by(n0, "bob").await, [0; 0]);
}

/// Rows that are already stored, and more than one answer can carry, are filled
/// by the node that can be reached while another cannot, and the rows of that
/// one once it is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_node_delays_only_its_own_correlations() {
    let nodes = n_node_cluster(3).await;
    let n0 = &nodes[0];
    n0.peers.fail_node(1).await;
    let long = "p".repeat(400);
    let message_shard = n0.store.shards()[0].1.clone();
    let rows = 600;
    for (n, node) in (1..).zip(&nodes[1..]) {
        let partition = node.engine.topology().local_partitions()[0];
        let instance = compose_key(partition, 100) as i64;
        let first = n * 10_000;
        let ids = format!(
            "WITH RECURSIVE n(i) AS (SELECT {first} UNION ALL SELECT i + 1 FROM n \
             WHERE i < {first} + {rows} - 1)"
        );
        message_shard
            .with_read_conn(|c| {
                c.execute(
                    &format!(
                        "INSERT INTO correlated_message_subscriptions (message_key, \
                         subscription_key, instance_key, element_instance_key, element_id, \
                         message_name, correlation_key, correlation_time_ms, partition_id) \
                         {ids} SELECT i, 5, ?1, 1, 'e', 'm', 'k', 0, 1 FROM n"
                    ),
                    [instance],
                )?;
                Ok(())
            })
            .expect("correlations");
        let owner = node.store.shard_for_partition(partition).expect("owned");
        owner
            .with_read_conn(|c| {
                c.execute(
                    "INSERT INTO process_definitions (process_id, key, version, xml) \
                     VALUES (?1, 21, 3, '')",
                    [&long],
                )?;
                c.execute(
                    &format!(
                        "INSERT INTO message_correlation_definitions (message_key, \
                         subscription_key, instance_key, process_definition_key) \
                         {ids} SELECT i, 5, ?1, '21' FROM n"
                    ),
                    [instance],
                )?;
                Ok(())
            })
            .expect("consumptions");
    }
    let filled = |first: u64| {
        let all = message_shard.correlated_message_subscriptions();
        all.iter()
            .filter(|r| (first..first + 10_000).contains(&r.message_key))
            .filter(|r| r.definition.as_ref().is_some_and(|d| d.process_id == long))
            .count()
    };
    eventually("node 2 fills its rows", async || filled(20_000) == rows).await;
    assert_eq!(filled(10_000), 0);
    n0.peers.heal_node(1).await;
    eventually("node 1 fills its rows", async || filled(10_000) == rows).await;
}

/// The asking node gives up after [`ASK`](crate::correlation_peers::ASK), and
/// asks again at its next interval. An answer that waits for a stalled store
/// ends then too, so the abandoned ones do not pile up.
#[tokio::test]
async fn an_answer_that_waits_for_a_stalled_store_ends_with_the_request() {
    use futures_util::FutureExt as _;

    let server = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let (partition, shard) = server.store.shards()[0].clone();
    let request = serde_json::json!({ "correlationDefinitions": {
        "partition": partition,
        "correlations": [[compose_key(partition, 100), 1, 5]],
    }});
    crate::store_read::tests::while_held(&shard, async {
        tokio::time::pause();
        let mut answer = std::pin::pin!(server.answer_read_model_peer(request.clone()));
        assert!(
            answer.as_mut().now_or_never().is_none(),
            "the store is held"
        );
        tokio::time::advance(crate::correlation_peers::ASK * 2).await;
        let ended = answer.as_mut().now_or_never();
        assert_eq!(ended.map(|(status, _)| status), Some(503));
        tokio::time::resume();
    })
    .await;
    let (status, body) = server.answer_read_model_peer(request).await;
    assert_eq!(status, 200, "{body}");
}
