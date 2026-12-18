use super::*;

#[test]
fn a_forwarded_evaluation_keeps_client_rejections_including_forbidden() {
    for s in [400, 403, 404, 503] {
        assert_eq!(forwarded_evaluation_rejection(s, "d".into()).0, s);
    }
    assert_eq!(forwarded_evaluation_rejection(409, "d".into()).0, 500);
    assert_eq!(forwarded_evaluation_rejection(502, "d".into()).0, 500);
}

#[test]
fn a_post_send_transport_failure_is_not_retryable() {
    use nano_server_raft::peer::PeerError;
    for e in [PeerError::Closed, PeerError::Timeout] {
        let (status, msg) = forwarded_evaluation_transport_error(&e);
        assert_eq!(status, 500, "{e}");
        assert!(msg.contains("outcome is unknown"), "{msg}");
    }
    assert_eq!(
        forwarded_evaluation_transport_error(&PeerError::NotSent).0,
        503
    );
}

#[test]
fn only_a_typed_placement_failure_is_forwarded() {
    assert!(
        CreateApplyError::Placement((503, "this node leads no partition; retry".into()))
            .retryable_on_peer()
    );
    // An engine rejection keeps its status and is never retried on a peer,
    // even a 503 (a deletion fence still being applied across partitions).
    for (status, message) in [
        (503, "process definition is being deleted; retry"),
        (500, "raft propose failed: batcher reply dropped"),
        (400, "bad"),
    ] {
        let e = CreateApplyError::Other((status, message.into()));
        assert!(!e.retryable_on_peer());
        assert_eq!(e.into_status(), (status, message.to_string()));
    }
}

#[test]
fn the_forwarded_reply_keeps_only_root_creations_without_variables() {
    let created = |key: u64, parent: Option<u64>| Event::ProcessInstanceCreated {
        instance_key: key,
        process_id: "p".into(),
        variables: [(
            "big".to_string(),
            nanobpmn_engine_core::Value::Str("x".repeat(64)),
        )]
        .into_iter()
        .collect(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 7,
        version: 1,
        parent_process_instance_key: parent,
        parent_element_instance_key: parent,
    };
    let events = vec![
        created(1, None),
        created(2, Some(1)),
        Event::ProcessInstanceTerminating { instance_key: 1 },
        // An inline business-rule task's evaluation inside instance 1.
        decision_evaluated(1),
    ];
    let reply = forwarded_evaluation_reply_events(&events);
    assert_eq!(reply.len(), 1);
    match &reply[0] {
        Event::ProcessInstanceCreated {
            instance_key,
            variables,
            ..
        } => {
            assert_eq!(*instance_key, 1);
            assert!(variables.is_empty());
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        conditional_start_instances(&reply).len(),
        conditional_start_instances(&events).len()
    );
}

fn decision_evaluated(instance_key: u64) -> Event {
    Event::DecisionEvaluated {
        instance_key,
        element_instance_key: instance_key,
        element_id: "rule".into(),
        decision_key: 9,
        decision_id: "d".into(),
        decision_output: nanobpmn_engine_core::Value::Null,
        evaluated_decisions: Vec::new(),
        evaluated_at: 0,
        decision_evaluation_key: 11,
        failure: None,
        decision_requirements_key: 0,
        decision_requirements_id: String::new(),
    }
}

#[test]
fn the_forwarded_reply_keeps_the_standalone_decision_evaluation() {
    let events = vec![decision_evaluated(0)];
    let reply = forwarded_evaluation_reply_events(&events);
    assert_eq!(reply.len(), 1);
    assert!(is_standalone_decision_evaluation(&reply[0]));
    assert!(!is_standalone_decision_evaluation(&decision_evaluated(3)));
}

#[test]
fn a_forwarded_conditional_start_outlasts_a_routing_retry() {
    let conditional = Command::EvaluateConditionalStartEvents {
        variables: Default::default(),
        process_definition_key: None,
    };
    let deadline = forwarded_evaluation_deadline(&conditional);
    // Commit, plus a first routing attempt that times out and a retry
    // after its backoff — and the whole re-drive budget.
    let one_retry = write_forward_timeout()
        + ROUTE_ATTEMPT_OBSERVE.max(write_forward_timeout()) * 2
        + ROUTE_REDRIVE.backoff(1);
    assert!(deadline > one_retry, "{deadline:?} <= {one_retry:?}");
    assert!(deadline >= write_forward_timeout() + publication_gate_deadline());
}
