use super::*;
use crate::rest::conditional_start_instances;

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

#[test]
fn a_recovery_the_leader_cannot_serve_is_an_unknown_outcome_not_a_retry() {
    let (status, msg) = forwarded_evaluation_unknown_on_leader();
    assert_eq!(status, 500);
    assert!(msg.contains("outcome is unknown"), "{msg}");
    // Relayed by the gateway unchanged: never turned into a retryable 503.
    let relayed = forwarded_evaluation_result(Ok(nano_server_raft::peer::PeerResult {
        status,
        body: Some(serde_json::Value::String(msg)),
    }))
    .err()
    .unwrap();
    assert_eq!(relayed.0, 500);
    assert!(relayed.1.contains("outcome is unknown"));
}

#[tokio::test]
async fn a_deduped_forward_applies_once_and_answers_duplicates_and_recoveries() {
    use crate::forwarded_evaluation_dedupe::Claim;
    let server = ServerImpl::default();
    let now = std::time::Instant::now();
    let reply = || ForwardedEvaluationReply {
        events: vec![decision_evaluated(0)],
        decision: None,
    };
    let Claim::Run(run) = server.forwarded_evaluations.claim("id", false, now) else {
        panic!("first frame runs");
    };
    server.forwarded_evaluations.publish(run, Ok(reply()), 1);
    // A duplicate and a recovery both read the recorded outcome, never
    // re-applying the command.
    for recover_only in [false, true] {
        let claim = server.forwarded_evaluations.claim("id", recover_only, now);
        let got = server
            .apply_forwarded_instance_less_create_deduped(
                Command::EvaluateConditionalStartEvents {
                    variables: Default::default(),
                    process_definition_key: None,
                },
                Some(claim),
            )
            .await
            .unwrap();
        assert_eq!(got.events.len(), 1);
    }
    let unknown = server.forwarded_evaluations.claim("other", true, now);
    let err = server
        .apply_forwarded_instance_less_create_deduped(
            Command::EvaluateConditionalStartEvents {
                variables: Default::default(),
                process_definition_key: None,
            },
            Some(unknown),
        )
        .await
        .unwrap_err();
    assert_eq!(err.0, 500);
}

#[test]
fn a_failed_or_skipped_recovery_keeps_the_original_unknown_outcome() {
    use nano_server_raft::peer::{PeerError, PeerResult};
    // Every recovery transport failure (incl. pre-send NotSent and Connect)
    // and a skipped recovery (no link / link without dedupe) must keep the
    // first attempt's unknown outcome: never a retryable 503 (#3692).
    let firsts = || [PeerError::Closed, PeerError::Timeout];
    for (i, first) in firsts().into_iter().enumerate() {
        let expected = forwarded_evaluation_result(Err(first)).err().unwrap().0;
        assert_ne!(expected, 503);
        let recoveries = [
            None,
            Some(Err(PeerError::NotSent)),
            Some(Err(PeerError::Connect("down".into()))),
            Some(Err(PeerError::Closed)),
            Some(Err(PeerError::Timeout)),
        ];
        for recovery in recoveries {
            let first = firsts().into_iter().nth(i).unwrap();
            let (status, _) =
                forwarded_evaluation_result(recovered_evaluation_result(first, recovery))
                    .err()
                    .unwrap();
            assert_eq!(status, expected);
        }
    }
    // A leader answer replaces the error.
    let ok = recovered_evaluation_result(
        PeerError::Timeout,
        Some(Ok(PeerResult {
            status: 500,
            body: None,
        })),
    )
    .unwrap();
    assert_eq!(ok.status, 500);
}

#[tokio::test]
async fn the_gateway_recovers_a_committed_evaluation_after_a_lost_reply() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use nano_server_raft::peer::{PeerError, PeerResult};

    use crate::forwarded_evaluation_dedupe::{Claim, ForwardedEvaluationDedupe, await_outcome};
    // A fake leader: the dedupe record plus an apply counter. Its first
    // frame commits and publishes, then the reply is lost (#3692 review).
    let leader = ForwardedEvaluationDedupe::<u32>::default();
    let applied = AtomicUsize::new(0);
    let now = std::time::Instant::now();
    let frame = |id: String, recover_only: bool| {
        let claim = leader.claim(&id, recover_only, now);
        let applied = &applied;
        let leader = &leader;
        async move {
            match claim {
                Claim::Run(run) => {
                    let key = applied.fetch_add(1, Ordering::SeqCst) as u32 + 41;
                    leader.publish(run, key, 4);
                    Err(PeerError::Timeout)
                }
                Claim::Wait(rx) => match await_outcome(rx).await {
                    Some(key) => Ok(PeerResult {
                        status: 200,
                        body: Some(serde_json::json!(key)),
                    }),
                    None => Ok(PeerResult {
                        status: 500,
                        body: None,
                    }),
                },
                Claim::Unknown | Claim::Busy => Ok(PeerResult {
                    status: 500,
                    body: None,
                }),
            }
        }
    };
    let got = forward_evaluation_with_recovery(
        frame("fwd-1".into(), false),
        Some("fwd-1".into()),
        |id, _| async move { Some(frame(id, true).await) },
    )
    .await
    .unwrap();
    assert_eq!(got.status, 200);
    assert_eq!(got.body, Some(serde_json::json!(41)));
    assert_eq!(applied.load(Ordering::SeqCst), 1, "applied exactly once");

    // Without a forward id (a leader that does not dedupe) no recovery runs.
    let skipped = forward_evaluation_with_recovery(
        async { Err::<PeerResult, _>(PeerError::Timeout) },
        None,
        |_, _| async { panic!("no recovery without a forward id") },
    )
    .await;
    assert!(matches!(skipped, Err(PeerError::Timeout)));
}
