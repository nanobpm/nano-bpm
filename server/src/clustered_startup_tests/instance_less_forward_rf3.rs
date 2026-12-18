//! #3680: a gateway that leads no Raft partition (a non-voting observer,
//! ADR 0072, or a voter after a leadership rebalance) must FORWARD the
//! instance-less creates — a standalone decision evaluation and an unkeyed
//! conditional start evaluation — to a partition leader over the
//! `ForwardInstanceLessCreate` peer frame, instead of shedding the 503
//! `this node leads no partition; retry` that `apply_create_command` answers.
//!
//! Node 0 is made to lead nothing by shutting down its Raft groups while its
//! gateway stays up, exactly like the `createProcessInstance` leads-nothing
//! forward tests.

use super::*;

/// `cond-start` with a conditional start event satisfied by `amount > 100`.
fn conditional_start_process() -> ProcessDefinition {
    ProcessBuilder::new("cond-start")
        .conditional_start_event("start", "=amount > 100")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid conditional start process")
}

/// Shuts down every Raft group `node0` hosts once it has observed a peer
/// leader, and waits until the survivors re-elect a leader for each.
async fn make_node0_lead_nothing(node0: &ServerImpl, node1: &ServerImpl, node2: &ServerImpl) {
    wait_until_observes_peer_leader(node0).await;
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    for p in 0..3u64 {
        let _ = wait_new_leader(node1, node2, p).await;
    }
}

async fn shutdown_all(nodes: [&ServerImpl; 2]) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decision_evaluation_on_a_node_that_leads_nothing_forwards_to_a_peer_leader() {
    use apis::decision_definition::EvaluateDecisionResponse as Resp;
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert("greet-drg".to_string(), "greet.dmn".to_string());
    let (_r, events) = node0
        .deploy_resources_locally(
            Vec::new(),
            &std::collections::HashMap::new(),
            vec![issue_1292_drg("hallo")],
            &drg_names,
            "<default>",
        )
        .await
        .expect("deploy the DRG on the owner");
    for node in [&node1, &node2] {
        node.install_replicated_deployment(events.to_vec(), None)
            .await
            .expect("deployment install");
    }

    make_node0_lead_nothing(&node0, &node1, &node2).await;

    let mut variables = std::collections::HashMap::new();
    variables.insert(
        "lang".to_string(),
        nanobpm_gateway_rest::types::Object(serde_json::json!("de")),
    );
    let mut by_id = models::DecisionEvaluationById::new("root".to_string());
    by_id.variables = Some(variables);
    let resp = node0
        .evaluate_decision_impl(
            &models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id),
        )
        .await
        .expect("evaluate returns a response");
    let result = match resp {
        Resp::Status200_TheDecisionWasEvaluated(r) => r,
        other => panic!("a leads-nothing evaluation should forward and 200, got {other:?}"),
    };
    let key: u64 = result
        .decision_evaluation_key
        .0
        .parse()
        .expect("numeric evaluation key");

    // The evaluation was journaled on the minting partition's (new) leader.
    let p = nanobpmn_engine_core::partition_of(key);
    let leader = wait_new_leader(&node1, &node2, p).await;
    let mut projected = false;
    for _ in 0..250 {
        if !leader
            .store
            .decision_instances_by_evaluation_key(key)
            .is_empty()
        {
            projected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        projected,
        "the forwarded evaluation is committed on the peer leader's partition"
    );

    shutdown_all([&node1, &node2]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conditional_evaluation_on_a_node_that_leads_nothing_forwards_to_a_peer_leader() {
    use apis::conditional::EvaluateConditionalsResponse as Resp;
    let (node0, node1, node2, _handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, vec![conditional_start_process()])
            .await;

    make_node0_lead_nothing(&node0, &node1, &node2).await;

    let body = models::ConditionalEvaluationInstruction {
        tenant_id: None,
        process_definition_key: None,
        variables: [(
            "amount".to_string(),
            nanobpm_gateway_rest::types::Object(serde_json::json!(1000)),
        )]
        .into_iter()
        .collect(),
    };
    let resp = node0
        .evaluate_conditionals_impl(&body)
        .await
        .expect("evaluate returns a response");
    let result = match resp {
        Resp::Status200_SuccessfullyEvaluatedRoot(r) => r,
        other => {
            panic!("a leads-nothing conditional evaluation should forward and 200, got {other:?}")
        }
    };
    assert_eq!(
        result.process_instances.len(),
        1,
        "the satisfied conditional start event starts exactly one instance"
    );
    let instance_key: u64 = result.process_instances[0]
        .process_instance_key
        .0
        .parse()
        .expect("numeric instance key");

    let p = nanobpmn_engine_core::partition_of(instance_key);
    let leader = wait_new_leader(&node1, &node2, p).await;
    let handle = leader
        .engine_handle_for(p)
        .expect("the leader materializes the instance's partition");
    let mut present = false;
    for _ in 0..200 {
        if handle
            .with(move |journal| journal.engine().instance(instance_key).is_some())
            .await
        {
            present = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        present,
        "the forwarded conditional start is committed on the peer leader's partition"
    );

    shutdown_all([&node1, &node2]).await;
}

/// The receiving side never turns the frame into a generic command seam:
/// anything but a decision or conditional evaluation is refused with 400,
/// before any apply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_instance_less_create_refuses_any_other_command() {
    let (node0, node1, node2) = boot_rf3_intake_cluster().await;
    let err = node0
        .apply_forwarded_instance_less_create(Command::CancelInstance {
            instance_key: 1,
            terminate_suspended: false,
        })
        .await
        .expect_err("a non-evaluation command is refused");
    assert_eq!(err.0, 400, "refused as a bad request: {err:?}");
    shutdown_all([&node1, &node2]).await;
    for p in 0..3u64 {
        if let Some(part) = node0.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
}
