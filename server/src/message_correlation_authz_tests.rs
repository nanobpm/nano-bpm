//! #3454: `POST /messages/correlation` is authorized against the process the
//! message correlates to (`CREATE_PROCESS_INSTANCE` for a message start,
//! `UPDATE_PROCESS_INSTANCE` for an open subscription), never by
//! `MESSAGE:CREATE`, which only authorizes a publication.

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::CallerClaims;
use nanobpmn_engine_core::identity::authz::AuthorizationPolicy;
use nanobpmn_engine_core::identity::{
    AuthorizationResourceType, AuthorizationSpec, IdentityCommand, OwnerType, PermissionType,
    ResourceMatcher,
};

use super::*;

fn alice() -> Option<CallerClaims> {
    Some(CallerClaims::user("alice"))
}

async fn grant(
    server: &ServerImpl,
    resource_type: AuthorizationResourceType,
    resource: ResourceMatcher,
    permission: PermissionType,
) {
    server
        .apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "alice".into(),
            resource_type,
            resource,
            permissions: [permission].into_iter().collect(),
        }))
        .await
        .expect("grant applies");
}

/// An enforcing single-node server with `starter` (message start on `go`)
/// deployed and alice granted only `MESSAGE:CREATE`.
async fn enforcing_server_with_message_start() -> ServerImpl {
    let server = ServerImpl::default();
    enforce_with_message_start(&server).await;
    server
}

/// Deploys `starter`, enables enforcement and grants alice only
/// `MESSAGE:CREATE` on `server`.
async fn enforce_with_message_start(server: &ServerImpl) {
    let starter = nanobpmn_engine_core::ProcessBuilder::new("starter")
        .message_start_event("start", "go")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid model");
    let mut names = std::collections::HashMap::new();
    names.insert(starter.id.clone(), "starter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![starter],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    grant(
        server,
        AuthorizationResourceType::Message,
        ResourceMatcher::Any,
        PermissionType::Create,
    )
    .await;
}

async fn correlate(server: &ServerImpl) -> apis::message::CorrelateMessageResponse {
    let body = models::MessageCorrelationRequest::new("go".to_string());
    caller_scope::scope(alice(), server.correlate_message_impl(&body))
        .await
        .expect("handler answers")
}

#[tokio::test]
async fn correlation_with_only_message_create_is_forbidden() {
    let server = enforcing_server_with_message_start().await;
    let resp = correlate(&server).await;
    match &resp {
        apis::message::CorrelateMessageResponse::Status403_Forbidden(problem) => assert!(
            format!("{problem:?}").contains("CREATE_PROCESS_INSTANCE"),
            "names the missing permission: {problem:?}"
        ),
        other => panic!("MESSAGE:CREATE must not authorize a correlation: {other:?}"),
    }
}

#[tokio::test]
async fn correlation_authorized_on_the_matched_process_is_accepted() {
    let server = enforcing_server_with_message_start().await;
    grant(
        &server,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("starter".into()),
        PermissionType::CreateProcessInstance,
    )
    .await;
    let resp = correlate(&server).await;
    assert!(
        matches!(
            resp,
            apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(_)
        ),
        "a grant on the matched process authorizes the correlation: {resp:?}"
    );
}

/// The same caller can still PUBLISH with `MESSAGE:CREATE` alone: the
/// publication check is unchanged.
#[tokio::test]
async fn publication_still_needs_only_message_create() {
    let server = enforcing_server_with_message_start().await;
    let body = models::MessagePublicationRequest::new("go".to_string());
    let resp = caller_scope::scope(alice(), server.publish_message_impl(&body))
        .await
        .expect("handler answers");
    assert!(
        matches!(
            resp,
            apis::message::PublishMessageResponse::Status200_TheMessageWasPublished(_)
        ),
        "{resp:?}"
    );
}

/// Rolling upgrade (#3454): beside a peer without correlation authorization
/// the flag is withheld while enforcement is off (no check runs, nothing
/// differs) and the correlation is refused 503 while it is on, never
/// authorized by the publication rule.
#[tokio::test]
async fn correlation_authz_waits_for_every_peer() {
    use nano_falcon_protocol::cluster_join::{
        FEATURE_MESSAGE_CORRELATION_AUTHZ, LOCAL_CLUSTER_FEATURES,
    };
    let topology = || {
        cluster::Topology::genesis(cluster::ClusterSettings {
            node_id: 0,
            peers: vec![
                "http://127.0.0.1:1".to_string(),
                "http://127.0.0.1:2".to_string(),
            ],
            num_partitions: 1,
            replication_factor: 2,
            observers: Vec::new(),
        })
    };
    let legacy: Vec<&str> = LOCAL_CLUSTER_FEATURES
        .iter()
        .copied()
        .filter(|f| *f != FEATURE_MESSAGE_CORRELATION_AUTHZ)
        .collect();

    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server.peers.seed_link_with_features(node, &legacy).await;
    }
    // Refused whatever the policy: a policy read here could race an
    // enforcement change that lands before the command applies.
    assert!(server.correlation_authz_ready().await.is_err());
    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    assert!(server.correlation_authz_ready().await.is_err());

    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server
            .peers
            .seed_link_with_features(node, LOCAL_CLUSTER_FEATURES)
            .await;
    }
    assert_eq!(server.correlation_authz_ready().await, Ok(()));
}

/// #3454: a synchronous correlation is authorized on EVERY partition it
/// reaches (each matches different processes), so no target after the
/// first runs unattributed.
#[tokio::test]
async fn a_synchronous_correlation_keeps_every_target_attributed() {
    let caller = nanobpmn_engine_core::CallerClaims {
        authorized_username: Some("alice".into()),
        ..Default::default()
    };
    let seen = std::sync::Mutex::new(Vec::new());
    let out = nano_server_storage::caller_scope::scope(
        Some(caller),
        apply_keyed_targets(vec![1, 0], Some(7), message_key_of, true, |target, _| {
            let seen = &seen;
            async move {
                let who = nano_server_storage::caller_scope::current()
                    .and_then(|c| c.authorized_username);
                seen.lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push((target, who));
                RoutedApply::Applied(Default::default())
            }
        }),
    )
    .await;
    assert_eq!(out.applied, vec![1, 0]);
    let alice = Some("alice".to_string());
    assert_eq!(
        seen.into_inner().unwrap_or_else(|e| e.into_inner()),
        vec![(1, alice.clone()), (0, alice)],
    );
}

/// #3454: a synchronous correlation refused by a later partition after
/// the earlier ones correlated NOTHING delivered nothing: the refusal
/// stands (a 403, not an ambiguous retry). Once an earlier partition did
/// correlate, it stays the partial (ambiguous) outcome.
#[tokio::test]
async fn a_correlation_refused_after_an_empty_match_is_a_rejection() {
    let (_, applied, failed, rejected) =
        apply_publish_targets(vec![3, 0], Some(9), true, |t, _| {
            std::future::ready(if t == 3 {
                RoutedApply::Applied(Default::default())
            } else {
                RoutedApply::Failed(403, "forbidden".into())
            })
        })
        .await;
    assert_eq!(applied, vec![3]);
    assert!(!failed);
    assert_eq!(rejected, Some((403, "forbidden".to_string())));

    // A publication keeps the #2609 rule: partial, never a rejection.
    let (_, _, failed, rejected) = apply_publish_targets(vec![3, 0], Some(9), false, |t, _| {
        std::future::ready(if t == 3 {
            RoutedApply::Applied(Default::default())
        } else {
            RoutedApply::Failed(403, "forbidden".into())
        })
    })
    .await;
    assert!(failed);
    assert!(rejected.is_none());

    let correlated = vec![Event::MessageCorrelated {
        subscription_key: 41,
        message_key: 9,
        instance_key: 42,
        element_instance_key: 43,
        element_id: "catch".into(),
        variables: Default::default(),
        boundary_element_id: None,
    }];
    let (_, _, failed, rejected) = apply_publish_targets(vec![3, 0], Some(9), true, |t, _| {
        std::future::ready(if t == 3 {
            RoutedApply::Applied(correlated.clone().into())
        } else {
            RoutedApply::Failed(403, "forbidden".into())
        })
    })
    .await;
    assert!(failed, "an earlier partition delivered: partial");
    assert!(rejected.is_none());
}

/// #3454: with two local partitions, a correlation whose hash partition
/// applied without matching and whose message start on partition 0 is
/// refused answers the refusal (403), not the 404 of an empty match.
#[tokio::test]
async fn a_refused_message_start_after_an_unmatched_hash_partition_is_forbidden() {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://127.0.0.1:1".to_string()],
        num_partitions: 2,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let journals: Vec<Journal> = (0..2).map(Journal::in_memory_partition).collect();
    let server = build_server_in_memory(journals, topology);
    enforce_with_message_start(&server).await;
    let key = (0..64)
        .map(|i| format!("k{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 2) == 1)
        .expect("some key hashes to partition 1");
    let mut body = models::MessageCorrelationRequest::new("go".to_string());
    body.correlation_key = Some(key);
    let response = caller_scope::scope(alice(), server.correlate_message_impl(&body))
        .await
        .expect("handler answers");
    assert!(
        matches!(
            response,
            apis::message::CorrelateMessageResponse::Status403_Forbidden(_)
        ),
        "{response:?}"
    );
}

/// A message start partition 0 dispatched to another partition: delivery
/// with no local instance key (#3454 review).
fn dispatched_start() -> Event {
    Event::StartInstanceDispatched {
        process_id: "p".into(),
        start_element_id: "start".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        target_partition: 1,
        message_start: None,
        delivery_key: 7,
        source_definition_key: 0,
        ack_protocol: true,
    }
}

/// #3454 review: a dispatched start is delivery even though it carries no
/// instance key, so a later refusal of the same correlation stays partial
/// (ambiguous), never a definite rejection. Covers the local events and the
/// peer reply that carries the same fact.
#[tokio::test]
async fn a_correlation_refused_after_a_dispatched_start_is_partial() {
    assert!(correlation_delivered(&[dispatched_start()]));
    assert!(!correlation_delivered(&[]));
    let (_, _, failed, rejected) = apply_publish_targets(vec![0, 3], Some(9), true, |t, _| {
        std::future::ready(if t == 0 {
            RoutedApply::Applied(vec![dispatched_start()].into())
        } else {
            RoutedApply::Failed(403, "forbidden".into())
        })
    })
    .await;
    assert!(failed, "partition 0 dispatched a start: partial");
    assert!(rejected.is_none());

    let reply = |correlated: serde_json::Value| {
        serde_json::json!({
            "messageKey": "9",
            "correlatedInstanceKey": null,
            (PEER_MESSAGE_CORRELATED_FIELD): correlated,
        })
    };
    assert!(peer_reply_correlated(Some(&reply(serde_json::json!(true)))));
    assert!(!peer_reply_correlated(Some(&reply(serde_json::json!(
        false
    )))));
    assert!(!peer_reply_correlated(Some(
        &serde_json::json!({ "messageKey": "9" })
    )));
    assert!(peer_reply_correlated(Some(
        &serde_json::json!({ "correlatedInstanceKey": "42" })
    )));
    assert!(!peer_reply_correlated(None));
}

/// #3454 review (red-first): a correlation whose hash partition correlated an
/// authorized catch while partition 0 then refused the unauthorized message
/// start must not answer 200 with the earlier instance key (hiding the
/// refusal), nor the 403 of a correlation that delivered nothing: one
/// partition DID correlate, so the outcome is unknown (500).
#[tokio::test]
async fn a_correlation_refused_after_an_authorized_catch_is_an_unknown_outcome() {
    let server = subscription_placement_tests::single_node_multi_partition();
    server
        .deploy_centralized(
            vec![(
                "await-payment.bpmn".into(),
                subscription_placement_tests::MESSAGE_CATCH_BPMN.into(),
            )],
            "<default>".into(),
        )
        .await
        .expect("the catch process deploys");
    let starter = nanobpmn_engine_core::ProcessBuilder::new("starter")
        .message_start_event("start", "payment-received")
        .end_event("end")
        .connect("start", "end")
        .build()
        .expect("valid model");
    let mut names = std::collections::HashMap::new();
    names.insert(starter.id.clone(), "starter.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![starter],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    // A parked catch whose subscription hashes to a partition other than 0,
    // so the hash partition applies before partition 0's message start.
    let order = (0..64)
        .map(|i| format!("order-{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 4) != 0)
        .expect("some key hashes off partition 0");
    let mut variables = std::collections::BTreeMap::new();
    variables.insert("orderId".to_string(), Value::Str(order.clone()));
    let (_, completed) = server
        .create_for_stream(Some("await-payment".into()), None, variables)
        .await
        .expect("create succeeds");
    assert!(!completed, "the instance parks at the message catch");

    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    grant(
        &server,
        AuthorizationResourceType::ProcessDefinition,
        // A wildcard: the catch's instance may live on another partition
        // than its canonical subscription (see `command_authz_tests`).
        ResourceMatcher::Any,
        PermissionType::UpdateProcessInstance,
    )
    .await;

    let mut body = models::MessageCorrelationRequest::new("payment-received".to_string());
    body.correlation_key = Some(order);
    let response = caller_scope::scope(alice(), server.correlate_message_impl(&body))
        .await
        .expect("handler answers");
    assert!(
        matches!(
            response,
            apis::message::CorrelateMessageResponse::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
        ),
        "a partial correlation is an unknown outcome: {response:?}"
    );
}

/// #3595 (red-first): a catch whose canonical subscription lives on another
/// partition than its instance is authorized against the subscribing
/// process, so a grant on that process alone correlates it whatever the
/// placement, while a grant on another process is refused.
#[tokio::test]
async fn a_process_scoped_grant_correlates_a_cross_partition_catch() {
    let server = subscription_placement_tests::single_node_multi_partition();
    server
        .deploy_centralized(
            vec![(
                "await-payment.bpmn".into(),
                subscription_placement_tests::MESSAGE_CATCH_BPMN.into(),
            )],
            "<default>".into(),
        )
        .await
        .expect("the catch process deploys");
    // Park instances until one's canonical subscription is placed off its
    // instance's partition.
    let mut order = None;
    for i in 0..64 {
        let key = format!("order-{i}");
        let mut variables = std::collections::BTreeMap::new();
        variables.insert("orderId".to_string(), Value::Str(key.clone()));
        let (instance, completed) = server
            .create_for_stream(Some("await-payment".into()), None, variables)
            .await
            .expect("create succeeds");
        assert!(!completed, "the instance parks at the message catch");
        if nanobpmn_engine_core::subscription_partition(&key, 4)
            != nanobpmn_engine_core::partition_of(instance)
        {
            order = Some(key);
            break;
        }
    }
    let order = order.expect("some catch is placed off its instance's partition");

    server
        .apply_identity_command(IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: false,
        }))
        .await
        .expect("policy applies");
    let mut body = models::MessageCorrelationRequest::new("payment-received".to_string());
    body.correlation_key = Some(order);

    // bob holds a grant on another process only: refused.
    server
        .apply_identity_command(IdentityCommand::CreateAuthorization(AuthorizationSpec {
            owner_type: OwnerType::User,
            owner_id: "bob".into(),
            resource_type: AuthorizationResourceType::ProcessDefinition,
            resource: ResourceMatcher::Id("another-process".into()),
            permissions: [PermissionType::UpdateProcessInstance]
                .into_iter()
                .collect(),
        }))
        .await
        .expect("grant applies");
    let response = caller_scope::scope(
        Some(CallerClaims::user("bob")),
        server.correlate_message_impl(&body),
    )
    .await
    .expect("handler answers");
    assert!(
        matches!(
            response,
            apis::message::CorrelateMessageResponse::Status403_Forbidden(_)
        ),
        "a grant on another process does not authorize it: {response:?}"
    );

    // alice holds a grant on the matched process only: accepted.
    grant(
        &server,
        AuthorizationResourceType::ProcessDefinition,
        ResourceMatcher::Id("await-payment".into()),
        PermissionType::UpdateProcessInstance,
    )
    .await;
    let response = caller_scope::scope(alice(), server.correlate_message_impl(&body))
        .await
        .expect("handler answers");
    assert!(
        matches!(
            response,
            apis::message::CorrelateMessageResponse::Status200_TheMessageIsCorrelatedToOneOrMoreProcessInstances(_)
        ),
        "a grant on the subscribing process authorizes it on any partition: {response:?}"
    );
}

/// #3595 rolling upgrade: the canonical subscription's process id rides on a
/// routed open only while every peer records it.
#[tokio::test]
async fn the_subscription_process_id_waits_for_every_peer() {
    use nano_falcon_protocol::cluster_join::{
        FEATURE_SUBSCRIPTION_PROCESS_ID, LOCAL_CLUSTER_FEATURES,
    };
    let topology = || {
        cluster::Topology::genesis(cluster::ClusterSettings {
            node_id: 0,
            peers: vec![
                "http://127.0.0.1:1".to_string(),
                "http://127.0.0.1:2".to_string(),
            ],
            num_partitions: 2,
            replication_factor: 2,
            observers: Vec::new(),
        })
    };
    let correlation_key = (0..64)
        .map(|i| format!("k{i}"))
        .find(|k| nanobpmn_engine_core::subscription_partition(k, 2) == 1)
        .expect("some key hashes to partition 1");
    let opening = Event::MessageSubscriptionOpening {
        subscription_key: nanobpmn_engine_core::compose_key(0, 10),
        instance_key: nanobpmn_engine_core::compose_key(0, 11),
        element_instance_key: nanobpmn_engine_core::compose_key(0, 12),
        element_id: "catch".into(),
        message_name: "m".into(),
        correlation_key,
        kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
        delivery_key: nanobpmn_engine_core::compose_key(0, 13),
        start_message_key: None,
        process_id: Some("waiter".into()),
    };
    let routed_process_id = |routed: Option<(u64, Command)>| match routed {
        Some((1, Command::OpenMessageSubscription { process_id, .. })) => process_id,
        other => panic!("a routed open to partition 1: {other:?}"),
    };

    let legacy: Vec<&str> = LOCAL_CLUSTER_FEATURES
        .iter()
        .copied()
        .filter(|f| *f != FEATURE_SUBSCRIPTION_PROCESS_ID)
        .collect();
    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    server.peers.seed_link_with_features(1, &legacy).await;
    server
        .peers
        .seed_link_with_features(2, LOCAL_CLUSTER_FEATURES)
        .await;
    assert_eq!(
        routed_process_id(server.route_event_gated(&opening, 2).await),
        None
    );

    let server = build_server_in_memory(vec![Journal::in_memory()], topology());
    for node in [1, 2] {
        server
            .peers
            .seed_link_with_features(node, LOCAL_CLUSTER_FEATURES)
            .await;
    }
    assert_eq!(
        routed_process_id(server.route_event_gated(&opening, 2).await),
        Some("waiter".to_string())
    );
}

#[test]
fn only_a_synchronous_correlation_reports_a_partial_outcome() {
    use SyncCorrelationVerdict::{Settled, Unknown};
    // A publication keeps its semantics whatever happened.
    assert_eq!(
        synchronous_correlation_verdict(false, true, true, true, true),
        Settled
    );
    assert_eq!(
        synchronous_correlation_verdict(true, false, false, false, false),
        Settled
    );
    assert_eq!(
        synchronous_correlation_verdict(true, false, false, false, true),
        Settled
    );
    // A local failure or an ambiguous peer reply: unknown outcome.
    assert_eq!(
        synchronous_correlation_verdict(true, true, false, false, false),
        Unknown
    );
    assert_eq!(
        synchronous_correlation_verdict(true, false, true, false, false),
        Unknown
    );
}

/// #3454 review: a target never checked (a failed dial, a pre-send queue
/// failure, a non-leader 200 no-op) must not yield a definitive 200 or 404.
#[test]
fn an_unchecked_target_never_settles_a_synchronous_correlation() {
    use SyncCorrelationVerdict::{Undelivered, Unknown};
    // Something correlated elsewhere: the unchecked partition may also
    // have matched, so the outcome is unknown, never a 200.
    assert_eq!(
        synchronous_correlation_verdict(true, false, false, true, true),
        Unknown
    );
    // Nothing correlated and nothing may have applied: a definite,
    // retryable non-delivery, never a 404.
    assert_eq!(
        synchronous_correlation_verdict(true, false, false, true, false),
        Undelivered
    );
}

/// #3454 review: a target this node is merely the best-known writer of
/// (the static-owner fallback during a local leadership gap, with or without
/// peers) was skipped (`NotHere`), so it is unresolved until it provably
/// applied — the verdict derives it from the completed set alone.
#[test]
fn a_skipped_local_target_stays_unresolved() {
    use std::collections::HashSet;

    use SyncCorrelationVerdict::{Undelivered, Unknown};
    let unresolved = |done: &[u64]| {
        !buffered_publication_undelivered(5, &done.iter().copied().collect::<HashSet<_>>())
            .is_empty()
    };
    // Neither target applied (both skipped): never a 404.
    assert!(unresolved(&[]));
    assert_eq!(
        synchronous_correlation_verdict(true, false, false, unresolved(&[]), false),
        Undelivered
    );
    // Only the hash partition applied and correlated: never a 200.
    assert!(unresolved(&[5]));
    assert_eq!(
        synchronous_correlation_verdict(true, false, false, unresolved(&[5]), true),
        Unknown
    );
    assert!(unresolved(&[0]));
    assert!(!unresolved(&[5, 0]));
    // Hash partition 0 is the only target.
    assert!(buffered_publication_undelivered(0, &[0].into_iter().collect()).is_empty());
}

/// #3454 review: a pre-send peer failure (queue admission, lane down, a
/// failed dial) reached nobody, so it must not mark the outcome ambiguous;
/// a post-send failure must.
#[test]
fn only_a_post_send_peer_failure_is_ambiguous() {
    use nano_server_raft::peer::PeerError;
    assert!(!PeerError::NotSent.outcome_unknown());
    assert!(!PeerError::Connect("refused".into()).outcome_unknown());
    assert!(PeerError::Closed.outcome_unknown());
    assert!(PeerError::Timeout.outcome_unknown());
}
