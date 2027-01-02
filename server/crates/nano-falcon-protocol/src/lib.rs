//! Falcon protocol wire types (ADR 0064 Phase 2).
//!
//! The pure, `ServerImpl`-free surface of Nano's Falcon protocol (§13 of
//! `docs/falcon-design.md`): the [`ClientFrame`]/[`ServerFrame`] tagged unions
//! exchanged over the WebSocket, their payload enums ([`Channel`],
//! [`ReadKind`], [`UserTaskOp`]), and the intra-cluster handshake auth constant
//! ([`CLUSTER_SECRET_HEADER`]) / secret reader ([`cluster_secret_from_env`]).
//!
//! This crate exists so the two *frames-only* consumers — the peer uplink and
//! the raft transport in `nano-server-raft` — depend on the wire vocabulary
//! without pulling in the falcon **handlers/dispatcher**, which call 26
//! `ServerImpl` methods and therefore stay in the gateway binary
//! (`server/src/falcon.rs`, the Phase 3 seam). The binary re-exports everything
//! here (`pub(crate) use nano_falcon_protocol::*;`) so its handler code keeps
//! its unqualified `ClientFrame`/`ServerFrame` paths unchanged.

/// Upgrade-boundary derivation (#1702); compiled into `build.rs`, unit-tested here.
#[cfg(test)]
mod boundary_ledger;
pub mod cluster_join;
pub mod collection_page;
pub mod install_transfer;
pub mod reply_transfer;

use nanobpmn_engine_core::{Event, InstallStage};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[cfg(test)]
mod lease_contract_tests {
    use super::*;

    /// #963: the lease digest gained an additive `workers` list. A digest from
    /// an older node (no `workers`) still decodes, and an empty list is omitted
    /// so a worker-less digest is byte-identical to the old shape.
    #[test]
    fn lease_digest_workers_are_additive_on_the_wire() {
        let old = serde_json::json!({
            "type": "leaseDigest", "partition": 0, "leases": [[7, 1000]], "sentAt": 5
        });
        let frame: ClientFrame = serde_json::from_value(old.clone()).unwrap();
        let ClientFrame::LeaseDigest { workers, .. } = &frame else {
            panic!("decodes as a lease digest");
        };
        assert!(workers.is_empty());
        assert_eq!(serde_json::to_value(&frame).unwrap(), old);

        let new = serde_json::json!({
            "type": "leaseDigest", "partition": 0, "leases": [[7, 1000]], "sentAt": 5,
            "workers": [[7, "alice"]]
        });
        let frame: ClientFrame = serde_json::from_value(new.clone()).unwrap();
        assert_eq!(serde_json::to_value(&frame).unwrap(), new);

        // #4902: `activatedAt` is additive in the same way.
        let new = serde_json::json!({
            "type": "leaseDigest", "partition": 0, "leases": [[7, 1000]], "sentAt": 5,
            "workers": [[7, "alice"]], "activatedAt": [[7, 400]]
        });
        let frame: ClientFrame = serde_json::from_value(new.clone()).unwrap();
        assert_eq!(serde_json::to_value(&frame).unwrap(), new);
    }

    /// #1307: `PublishMessage` gained an additive `onlyPartitions` list (the
    /// partitions a scoped fan-out send still owes). A frame from an older node
    /// (no `onlyPartitions`) still decodes — as `None`, the legacy
    /// apply-every-local-target behaviour — so a mixed-version cluster keeps
    /// working during a rolling upgrade.
    #[test]
    fn publish_message_only_partitions_is_additive_on_the_wire() {
        let old = serde_json::json!({
            "type": "publishMessage", "corr": 1, "name": "m", "correlationKey": "k"
        });
        let frame: ClientFrame = serde_json::from_value(old).unwrap();
        let ClientFrame::PublishMessage {
            only_partitions, ..
        } = &frame
        else {
            panic!("decodes as a publish message");
        };
        assert_eq!(*only_partitions, None, "an unscoped frame decodes as None");

        let scoped = serde_json::json!({
            "type": "publishMessage", "corr": 2, "name": "m", "correlationKey": "k",
            "onlyPartitions": [1]
        });
        let frame: ClientFrame = serde_json::from_value(scoped).unwrap();
        let ClientFrame::PublishMessage {
            only_partitions, ..
        } = &frame
        else {
            panic!("decodes as a publish message");
        };
        assert_eq!(*only_partitions, Some(vec![1]));
    }

    /// #1434: `PublishMessage` gained an additive `messageKey` (the
    /// publication's pre-minted key). An older frame decodes as `None` (the
    /// peer mints), and an unset key is not serialized, so the legacy wire
    /// shape is unchanged.
    #[test]
    fn publish_message_message_key_is_additive_on_the_wire() {
        let old = serde_json::json!({
            "type": "publishMessage", "corr": 1, "name": "m", "correlationKey": "k"
        });
        let frame: ClientFrame = serde_json::from_value(old).unwrap();
        let ClientFrame::PublishMessage { message_key, .. } = &frame else {
            panic!("decodes as a publish message");
        };
        assert_eq!(*message_key, None);
        assert!(
            serde_json::to_value(&frame)
                .unwrap()
                .get("messageKey")
                .is_none()
        );

        let keyed = serde_json::json!({
            "type": "publishMessage", "corr": 2, "name": "m", "correlationKey": "k",
            "messageKey": "2251799813685249"
        });
        let frame: ClientFrame = serde_json::from_value(keyed.clone()).unwrap();
        let ClientFrame::PublishMessage { message_key, .. } = &frame else {
            panic!("decodes as a publish message");
        };
        assert_eq!(message_key.as_deref(), Some("2251799813685249"));
        assert_eq!(
            serde_json::to_value(&frame).unwrap().get("messageKey"),
            keyed.get("messageKey")
        );
    }

    /// #1943: `PublishMessage` gained additive `timeToLive` / `messageId`
    /// (the publication's buffering options). A legacy frame decodes both as
    /// `None`, unset values are not serialized, and set ones round-trip in
    /// their camelCase spelling.
    #[test]
    fn publish_message_buffering_is_additive_on_the_wire() {
        let old = serde_json::json!({
            "type": "publishMessage", "corr": 1, "name": "m", "correlationKey": "k"
        });
        let frame: ClientFrame = serde_json::from_value(old).unwrap();
        let ClientFrame::PublishMessage {
            time_to_live,
            message_id,
            ..
        } = &frame
        else {
            panic!("decodes as a publish message");
        };
        assert_eq!((*time_to_live, message_id.as_deref()), (None, None));
        let wire = serde_json::to_value(&frame).unwrap();
        assert!(wire.get("timeToLive").is_none() && wire.get("messageId").is_none());

        let buffered = serde_json::json!({
            "type": "publishMessage", "corr": 2, "name": "m", "correlationKey": "k",
            "timeToLive": 60000, "messageId": "id-1"
        });
        let frame: ClientFrame = serde_json::from_value(buffered.clone()).unwrap();
        let ClientFrame::PublishMessage {
            time_to_live,
            message_id,
            ..
        } = &frame
        else {
            panic!("decodes as a publish message");
        };
        assert_eq!(
            (*time_to_live, message_id.as_deref()),
            (Some(60_000), Some("id-1"))
        );
        let wire = serde_json::to_value(&frame).unwrap();
        assert_eq!(wire.get("timeToLive"), buffered.get("timeToLive"));
        assert_eq!(wire.get("messageId"), buffered.get("messageId"));
    }

    /// #2168: the cluster signal fan-out frame round-trips in its camelCase
    /// wire spelling, carrying the broadcast's pre-minted key and the scoped
    /// partition list.
    #[test]
    fn broadcast_signal_round_trips_on_the_wire() {
        let wire = serde_json::json!({
            "type": "broadcastSignal", "corr": 3, "signalName": "go",
            "variables": {"a": 1}, "onlyPartitions": [1, 2],
            "operationReference": 7, "signalKey": "2251799813685249"
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::BroadcastSignal {
            signal_name,
            only_partitions,
            signal_key,
            ..
        } = &frame
        else {
            panic!("decodes as a signal broadcast");
        };
        assert_eq!(signal_name, "go");
        assert_eq!(only_partitions, &vec![1, 2]);
        assert_eq!(signal_key.as_deref(), Some("2251799813685249"));
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);

        // Unset key / reference are not serialized.
        let minimal = serde_json::json!({
            "type": "broadcastSignal", "corr": 4, "signalName": "go",
            "variables": null, "onlyPartitions": [0]
        });
        let frame: ClientFrame = serde_json::from_value(minimal.clone()).unwrap();
        assert_eq!(serde_json::to_value(&frame).unwrap(), minimal);
    }

    /// #1845: the cluster publication-gate probe round-trips on the wire in
    /// its camelCase spelling.
    #[test]
    fn await_pending_opens_round_trips_on_the_wire() {
        let wire = serde_json::json!({
            "type": "awaitPendingOpens", "corr": 9, "name": "m",
            "correlationKey": "k", "deadlineMs": 250
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::AwaitPendingOpens {
            corr,
            name,
            correlation_key,
            deadline_ms,
        } = &frame
        else {
            panic!("decodes as an await-pending-opens probe");
        };
        assert_eq!(
            (*corr, name.as_str(), correlation_key.as_str(), *deadline_ms),
            (9, "m", "k", 250)
        );
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #4714: the layout-group request round-trips on the wire.
    #[test]
    fn layout_group_round_trips_on_the_wire() {
        let wire = serde_json::json!({
            "type": "layoutGroup", "corr": 7, "rpc": {"hello": {"member": 1}}
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(frame, ClientFrame::LayoutGroup { corr: 7, .. }));
        assert_eq!(frame.corr(), 7);
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #3529: the follower read-index request round-trips on the wire in its
    /// camelCase spelling.
    #[test]
    fn raft_read_index_round_trips_on_the_wire() {
        let wire = serde_json::json!({
            "type": "raftReadIndex", "corr": 7, "partition": 1, "deadlineMs": 500
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::RaftReadIndex {
            corr,
            partition,
            deadline_ms,
        } = &frame
        else {
            panic!("decodes as a read-index request");
        };
        assert_eq!((*corr, *partition, *deadline_ms), (7, 1, 500));
        assert_eq!(frame.corr(), 7);
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #4603: the read-model peer request round-trips on the wire.
    #[test]
    fn read_model_peer_round_trips_on_the_wire() {
        let wire = serde_json::json!({
            "type": "readModelPeer", "corr": 7, "request": {"copy": {"partition": 1}}
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(frame, ClientFrame::ReadModelPeer { corr: 7, .. }));
        assert_eq!(frame.corr(), 7);
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #4684: the replica-lineage request round-trips on the wire.
    #[test]
    fn replica_lineage_round_trips_on_the_wire() {
        let wire = serde_json::json!({ "type": "replicaLineage", "corr": 9 });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ReplicaLineage {
                corr: 9,
                seal: None
            }
        ));
        assert_eq!(frame.corr(), 9);
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);

        let wire = serde_json::json!({
            "type": "replicaLineage", "corr": 9, "seal": { "partition": 3, "candidate": 1 }
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ReplicaLineage {
                seal: Some(LineageSeal {
                    partition: 3,
                    candidate: 1
                }),
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #4888: the replica-status request round-trips on the wire.
    #[test]
    fn replica_status_round_trips_on_the_wire() {
        let wire = serde_json::json!({ "type": "replicaStatus", "corr": 9 });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(frame, ClientFrame::ReplicaStatus { corr: 9 }));
        assert_eq!(frame.corr(), 9);
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #2925: the leader-quorum probe round-trips on the wire in its camelCase
    /// spelling.
    #[test]
    fn confirm_leader_quorum_round_trips_on_the_wire() {
        let wire = serde_json::json!({
            "type": "confirmLeaderQuorum", "corr": 4, "partition": 2, "deadlineMs": 900
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::ConfirmLeaderQuorum {
            corr,
            partition,
            deadline_ms,
        } = &frame
        else {
            panic!("decodes as a leader-quorum probe");
        };
        assert_eq!((*corr, *partition, *deadline_ms), (4, 2, 900));
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #1954: the resource-deletion forward round-trips its exact wire shape.
    #[test]
    fn delete_resource_wire_shape() {
        let wire = serde_json::json!({"type": "deleteResource", "corr": 5, "resourceKey": 42});
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::DeleteResource {
            corr,
            resource_key,
            operation_reference,
            delete_history,
            history_disposition,
        } = &frame
        else {
            panic!("decodes as a resource-deletion forward");
        };
        assert_eq!(
            (
                *corr,
                *resource_key,
                *operation_reference,
                *delete_history,
                *history_disposition
            ),
            (5, 42, None, false, false)
        );
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        // The operationReference rides additively on the wire.
        let wire = serde_json::json!({
            "type": "deleteResource", "corr": 5, "resourceKey": 42, "operationReference": 77
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::DeleteResource {
            operation_reference,
            ..
        } = &frame
        else {
            panic!("decodes as a resource-deletion forward");
        };
        assert_eq!(*operation_reference, Some(77));
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        // deleteHistory rides additively too, so the owner can re-validate.
        let wire = serde_json::json!({
            "type": "deleteResource", "corr": 5, "resourceKey": 42, "deleteHistory": true
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::DeleteResource { delete_history, .. } = &frame else {
            panic!("decodes as a resource-deletion forward");
        };
        assert!(*delete_history);
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        // #3476: the disposition request rides additively too.
        let wire = serde_json::json!({
            "type": "deleteResource", "corr": 5, "resourceKey": 42, "historyDisposition": true
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::DeleteResource {
            history_disposition,
            ..
        } = &frame
        else {
            panic!("decodes as a resource-deletion forward");
        };
        assert!(*history_disposition);
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #1954: the per-partition resource-deletion copy round-trips its exact
    /// wire shape.
    #[test]
    fn apply_resource_deletion_wire_shape() {
        let wire = serde_json::json!({
            "type": "applyResourceDeletion", "corr": 5, "partition": 2,
            "resourceKey": 42, "kind": "DecisionRequirements"
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ApplyResourceDeletion {
                corr: 5,
                partition: 2,
                resource_key: 42,
                kind: nanobpmn_engine_core::DeletedResourceKind::DecisionRequirements,
                operation_reference: None,
                drain: false,
            }
        ));
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        // #3209: a drain-stamped copy carries the stamp on the wire.
        let wire = serde_json::json!({
            "type": "applyResourceDeletion", "corr": 5, "partition": 2,
            "resourceKey": 42, "kind": "Process", "drain": true
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ApplyResourceDeletion { drain: true, .. }
        ));
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #2279: the per-partition deletion fence round-trips its exact wire
    /// shape and is never public.
    #[test]
    fn apply_resource_deletion_fence_wire_shape() {
        let wire = serde_json::json!({
            "type": "applyResourceDeletionFence", "corr": 6, "partition": 3,
            "resourceKey": 42, "release": true
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ApplyResourceDeletionFence {
                corr: 6,
                partition: 3,
                resource_key: 42,
                release: true,
                operation_reference: None,
                attempt: 0,
                drain: false,
            }
        ));
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        // #2447: an attempt-scoped fence carries its attempt on the wire.
        let wire = serde_json::json!({
            "type": "applyResourceDeletionFence", "corr": 7, "partition": 2,
            "resourceKey": 42, "release": false, "attempt": 3, "drain": true
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ApplyResourceDeletionFence {
                attempt: 3,
                release: false,
                drain: true,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #2179: the definition-suspension forward round-trips its exact wire
    /// shape (both selection forms) and its outcome body.
    #[test]
    fn set_process_definition_suspension_wire_shape() {
        let by_key = serde_json::json!({
            "type": "setProcessDefinitionSuspension", "corr": 3, "suspended": true,
            "selection": {"by": "key", "processDefinitionKey": 42}
        });
        let frame: ClientFrame = serde_json::from_value(by_key.clone()).unwrap();
        let ClientFrame::SetProcessDefinitionSuspension {
            corr,
            selection,
            suspended,
        } = &frame
        else {
            panic!("decodes as a definition-suspension forward");
        };
        assert_eq!(
            (*corr, selection, *suspended),
            (
                3,
                &DefinitionSelection::Key {
                    process_definition_key: 42
                },
                true
            )
        );
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), by_key);
        let by_id = serde_json::json!({
            "type": "setProcessDefinitionSuspension", "corr": 4, "suspended": false,
            "selection": {"by": "id", "processDefinitionId": "p", "version": 2}
        });
        let frame: ClientFrame = serde_json::from_value(by_id.clone()).unwrap();
        assert_eq!(serde_json::to_value(&frame).unwrap(), by_id);
        let outcome = DefinitionSuspensionOutcome {
            process_definition_key: 7,
            version: 1,
            changed: true,
        };
        assert_eq!(
            serde_json::to_value(outcome).unwrap(),
            serde_json::json!({"processDefinitionKey": 7, "version": 1, "changed": true})
        );
    }

    /// #2205: the cluster-wide definition-instance listing round-trips its
    /// exact wire shape and stays intra-cluster.
    #[test]
    fn list_definition_instances_wire_shape() {
        let wire = serde_json::json!({
            "type": "listDefinitionInstances", "corr": 5,
            "processDefinitionKeys": [7, 9], "suspended": true
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        let ClientFrame::ListDefinitionInstances {
            corr,
            process_definition_keys,
            suspended,
            terminating,
            ended,
            page,
        } = &frame
        else {
            panic!("decodes as a definition-instance listing");
        };
        assert!(!*ended, "absent `ended` decodes as false");
        assert!(page.is_none(), "absent `page` decodes as None");
        assert_eq!(
            (*corr, process_definition_keys.as_slice(), *suspended),
            (5, &[7u64, 9][..], true)
        );
        assert!(!*terminating, "absent `terminating` decodes as false");
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        let wire_t = serde_json::json!({
            "type": "listDefinitionInstances", "corr": 5,
            "processDefinitionKeys": [7], "suspended": false, "terminating": true
        });
        let frame_t: ClientFrame = serde_json::from_value(wire_t.clone()).unwrap();
        assert!(matches!(
            frame_t,
            ClientFrame::ListDefinitionInstances {
                terminating: true,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&frame_t).unwrap(), wire_t);
        // #2281: the additive `ended` flag round-trips its exact spelling.
        let wire_e = serde_json::json!({
            "type": "listDefinitionInstances", "corr": 6,
            "processDefinitionKeys": [7], "suspended": false, "ended": true
        });
        let frame_e: ClientFrame = serde_json::from_value(wire_e.clone()).unwrap();
        assert!(matches!(
            frame_e,
            ClientFrame::ListDefinitionInstances {
                ended: true,
                terminating: false,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&frame_e).unwrap(), wire_e);
    }

    /// #3374: the additive `page` cursor round-trips on every collection
    /// frame, and a frame without it keeps its pre-#3374 shape.
    #[test]
    fn collection_frames_carry_an_additive_page_cursor() {
        for wire in [
            serde_json::json!({
                "type": "listDefinitionInstances", "corr": 1,
                "processDefinitionKeys": [7], "suspended": false, "page": {"after": 42}
            }),
            serde_json::json!({
                "type": "listDecisionRequirementsEvaluations", "corr": 2,
                "decisionRequirementsKey": 11, "page": {"after": 42}
            }),
            serde_json::json!({
                "type": "listDecisionEvaluations", "corr": 3,
                "filter": {}, "page": {"after": 42}
            }),
        ] {
            let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
            let page = match &frame {
                ClientFrame::ListDefinitionInstances { page, .. }
                | ClientFrame::ListDecisionRequirementsEvaluations { page, .. }
                | ClientFrame::ListDecisionEvaluations { page, .. } => *page,
                other => panic!("unexpected frame {other:?}"),
            };
            assert_eq!(page.and_then(|p| p.after), Some(42));
            assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        }
        let first = serde_json::json!({
            "type": "listDecisionEvaluations", "corr": 3, "filter": {}, "page": {}
        });
        let frame: ClientFrame = serde_json::from_value(first.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ListDecisionEvaluations { page: Some(p), .. } if p.after.is_none()
        ));
        assert_eq!(serde_json::to_value(&frame).unwrap(), first);
    }

    /// #2478 review: the cluster-wide DRD evaluation listing round-trips its
    /// exact wire shape and stays intra-cluster.
    #[test]
    fn list_decision_requirements_evaluations_wire_shape() {
        let wire = serde_json::json!({
            "type": "listDecisionRequirementsEvaluations", "corr": 4,
            "decisionRequirementsKey": 11
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ListDecisionRequirementsEvaluations {
                corr: 4,
                decision_requirements_key: 11,
                page: None
            }
        ));
        assert_eq!(frame.corr(), 4);
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #3282: the all-owners instance fact collection round-trips its exact
    /// wire shape and stays intra-cluster.
    #[test]
    fn collect_instance_facts_wire_shape() {
        let wire = serde_json::json!({
            "type": "collectInstanceFacts", "corr": 6,
            "query": {"kind": "activeInstances"}
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            &frame,
            ClientFrame::CollectInstanceFacts { corr: 6, query, page: None }
                if query["kind"] == "activeInstances"
        ));
        assert_eq!(frame.corr(), 6);
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        // #3411: the additive paged form.
        let paged = serde_json::json!({
            "type": "collectInstanceFacts", "corr": 6,
            "query": {"kind": "activeInstances"}, "page": {"after": 9, "maxBytes": 100}
        });
        let frame: ClientFrame = serde_json::from_value(paged.clone()).unwrap();
        assert!(matches!(
            &frame,
            ClientFrame::CollectInstanceFacts { page: Some(p), .. } if p.after == Some(9)
        ));
        assert_eq!(serde_json::to_value(&frame).unwrap(), paged);
    }

    /// #3206 review: the filtered decision evaluation listing round-trips its
    /// exact wire shape and stays intra-cluster; the statistics read kind
    /// has a stable camelCase tag.
    #[test]
    fn list_decision_evaluations_wire_shape() {
        let wire = serde_json::json!({
            "type": "listDecisionEvaluations", "corr": 5,
            "filter": {"decisionDefinitionId": "d"}
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            &frame,
            ClientFrame::ListDecisionEvaluations { corr: 5, filter, page: None }
                if filter["decisionDefinitionId"] == "d"
        ));
        assert_eq!(frame.corr(), 5);
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
        assert_eq!(
            serde_json::to_value(ReadKind::ProcessInstanceElementStatistics).unwrap(),
            "processInstanceElementStatistics"
        );
    }

    /// #3740: the per-replica exporting-phase read round-trips its exact wire
    /// shape and stays intra-cluster.
    #[test]
    fn exporting_replica_phase_wire_shape() {
        let wire = serde_json::json!({
            "type": "exportingReplicaPhase", "corr": 4, "partition": 2
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::ExportingReplicaPhase {
                corr: 4,
                partition: 2
            }
        ));
        assert_eq!(frame.corr(), 4);
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #3782: the promotion-lineage discovery round-trips its exact wire
    /// shape and stays intra-cluster.
    #[test]
    fn promotion_lineages_wire_shape() {
        let wire = serde_json::json!({ "type": "promotionLineages", "corr": 9 });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(frame, ClientFrame::PromotionLineages { corr: 9 }));
        assert_eq!(frame.corr(), 9);
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #3278: the cluster-wide usage-metrics query round-trips its exact wire
    /// shape and stays intra-cluster.
    #[test]
    fn query_usage_metrics_wire_shape() {
        let wire = serde_json::json!({
            "type": "queryUsageMetrics", "corr": 3,
            "startTime": 10, "endTime": 20
        });
        let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            frame,
            ClientFrame::QueryUsageMetrics {
                corr: 3,
                start_time: 10,
                end_time: 20,
                assignee_after: None,
                snapshot: None,
            }
        ));
        assert_eq!(frame.corr(), 3);
        assert!(!frame.is_public());
        assert_eq!(serde_json::to_value(&frame).unwrap(), wire);
    }

    /// #1600 (#1556 step 4): `PublishMessage`, `RouteSubscription` and
    /// `InstallDeployment` gained an additive `operationReference`. A frame
    /// from an older node (no `operationReference`) still decodes — as `None`,
    /// the legacy unreferenced behaviour — so a mixed-version cluster keeps
    /// working during a rolling upgrade.
    #[test]
    fn routed_frames_operation_reference_is_additive_on_the_wire() {
        let old_publish = serde_json::json!({
            "type": "publishMessage", "corr": 1, "name": "m", "correlationKey": "k"
        });
        let frame: ClientFrame = serde_json::from_value(old_publish).unwrap();
        let ClientFrame::PublishMessage {
            operation_reference,
            ..
        } = &frame
        else {
            panic!("decodes as a publish message");
        };
        assert_eq!(*operation_reference, None);

        let new_publish = serde_json::json!({
            "type": "publishMessage", "corr": 2, "name": "m", "correlationKey": "k",
            "operationReference": 77
        });
        let frame: ClientFrame = serde_json::from_value(new_publish).unwrap();
        let ClientFrame::PublishMessage {
            operation_reference,
            ..
        } = &frame
        else {
            panic!("decodes as a publish message");
        };
        assert_eq!(*operation_reference, Some(77));

        let old_route = serde_json::json!({
            "type": "routeSubscription", "corr": 3,
            "event": {"MessageSubscriptionClosing": {
                "subscription_key": 1, "instance_key": 2, "element_instance_key": 3,
                "element_id": "e", "message_name": "m", "correlation_key": "k",
                "delivery_key": 0
            }}
        });
        let frame: ClientFrame = serde_json::from_value(old_route).unwrap();
        let ClientFrame::RouteSubscription {
            operation_reference,
            ..
        } = &frame
        else {
            panic!("decodes as a routed subscription");
        };
        assert_eq!(*operation_reference, None);

        let new_route = serde_json::json!({
            "type": "routeSubscription", "corr": 4, "operationReference": -5,
            "event": {"MessageSubscriptionClosing": {
                "subscription_key": 1, "instance_key": 2, "element_instance_key": 3,
                "element_id": "e", "message_name": "m", "correlation_key": "k",
                "delivery_key": 0
            }}
        });
        let frame: ClientFrame = serde_json::from_value(new_route).unwrap();
        let ClientFrame::RouteSubscription {
            operation_reference,
            ..
        } = &frame
        else {
            panic!("decodes as a routed subscription");
        };
        assert_eq!(*operation_reference, Some(-5));

        let old_install = serde_json::json!({
            "type": "installDeployment", "corr": 5, "events": []
        });
        let frame: ClientFrame = serde_json::from_value(old_install).unwrap();
        let ClientFrame::InstallDeployment {
            operation_reference,
            ..
        } = &frame
        else {
            panic!("decodes as an install deployment");
        };
        assert_eq!(*operation_reference, None);

        let new_install = serde_json::json!({
            "type": "installDeployment", "corr": 6, "events": [], "operationReference": 9
        });
        let frame: ClientFrame = serde_json::from_value(new_install).unwrap();
        let ClientFrame::InstallDeployment {
            operation_reference,
            ..
        } = &frame
        else {
            panic!("decodes as an install deployment");
        };
        assert_eq!(*operation_reference, Some(9));
    }

    /// #2284: the partition-log install is a distinct frame type, so a peer
    /// predating it (whose `ClientFrame` has only the legacy
    /// `installDeployment` broadcast) cannot decode it as a broadcast it would
    /// acknowledge without proposing anything into the partition's log. Its
    /// `version` round-trips, and the legacy frame never decodes as it.
    #[test]
    fn partition_log_install_is_a_distinct_frame_old_peers_cannot_mistake() {
        /// The pre-#2284 shape of the legacy broadcast frame.
        #[derive(Debug, Deserialize)]
        #[serde(tag = "type", rename_all = "camelCase")]
        #[allow(dead_code, reason = "decode-only mirror of the legacy frame")]
        enum LegacyFrame {
            #[serde(rename_all = "camelCase")]
            InstallDeployment {
                corr: u64,
                events: Vec<Event>,
                #[serde(default)]
                operation_reference: Option<i64>,
            },
        }
        let frame = ClientFrame::InstallDeploymentIntoPartition {
            corr: 7,
            version: INSTALL_INTO_PARTITION_VERSION,
            partition: 2,
            events: Vec::new(),
            stage: InstallStage::Publish,
            fragment: None,
        };
        let wire = serde_json::to_value(&frame).unwrap();
        assert_eq!(wire["type"], "installDeploymentIntoPartition");
        assert_eq!(wire["version"], INSTALL_INTO_PARTITION_VERSION);
        assert!(
            serde_json::from_value::<LegacyFrame>(wire.clone()).is_err(),
            "a pre-#2284 peer must reject the partition-log install, never ack it"
        );
        assert!(!frame.is_public());
        let ClientFrame::InstallDeploymentIntoPartition {
            version, partition, ..
        } = serde_json::from_value::<ClientFrame>(wire).unwrap()
        else {
            panic!("decodes as a partition-log install");
        };
        assert_eq!((version, partition), (INSTALL_INTO_PARTITION_VERSION, 2));
        // The legacy broadcast never decodes as a partition-log install.
        let legacy = serde_json::json!({"type": "installDeployment", "corr": 1, "events": []});
        assert!(matches!(
            serde_json::from_value::<ClientFrame>(legacy).unwrap(),
            ClientFrame::InstallDeployment { .. }
        ));
    }

    #[test]
    fn atomic_job_updates_preserve_empty_changesets_and_lease() {
        let wire = serde_json::json!({
            "type": "updateJob", "corr": 1, "jobKey": "42", "leaseToken": "opaque"
        });
        let frame: ClientFrame = serde_json::from_value(wire).unwrap();
        let decoded = serde_json::to_value(frame).unwrap();
        assert_eq!(decoded["leaseToken"], "opaque");
        assert!(decoded["retries"].is_null());
        assert!(decoded["timeout"].is_null());
    }

    #[test]
    fn activation_frames_preserve_lease_opt_in() {
        for value in [
            serde_json::json!({"type":"subscribe","jobType":"work","withLease":true}),
            serde_json::json!({"type":"activateJobs","corr":1,"jobType":"work","worker":"W","maxJobs":1,"withLease":true}),
        ] {
            let frame: ClientFrame = serde_json::from_value(value).unwrap();
            assert_eq!(serde_json::to_value(frame).unwrap()["withLease"], true);
        }
    }

    #[test]
    fn mutation_frames_preserve_opaque_lease_tokens() {
        for mut wire in [
            serde_json::json!({"type": "completeJob"}),
            serde_json::json!({"type": "failJob", "retries": 2}),
            serde_json::json!({"type": "throwError", "errorCode": "ERR"}),
            serde_json::json!({"type": "updateJobRetries", "retries": 2}),
            serde_json::json!({"type": "updateJobTimeout", "timeout": 1000}),
        ] {
            wire["corr"] = serde_json::json!(1);
            wire["jobKey"] = serde_json::json!("42");
            wire["leaseToken"] = serde_json::json!("opaque:not-a-number");
            let frame: ClientFrame = serde_json::from_value(wire.clone()).unwrap();
            let decoded = serde_json::to_value(frame).unwrap();
            for (field, value) in wire.as_object().unwrap() {
                assert_eq!(decoded.get(field), Some(value), "{}: {field}", wire["type"]);
            }
            assert_eq!(decoded["leaseToken"], "opaque:not-a-number");
        }
    }

    #[test]
    fn mutation_frames_accept_canonical_job_lease_token_alias() {
        // Deprecation window (#1283): the public `/falcon` client channel must
        // accept the canonical Camunda 8.10 `jobLeaseToken` name on job commands,
        // not just the pre-8.10 `leaseToken`, or a migrated client's fence would
        // be silently dropped onto the unfenced path. The two spellings are kept
        // as *distinct* fields (not a `serde` alias) so the handler can reconcile
        // them exactly as the REST boundary does — accept a matching dual-sent
        // pair and count legacy-name use for the migration metric — rather than
        // serde collapsing them (which rejects an equal pair as a duplicate field
        // and bypasses the shared reconciliation/counting rule).
        for mut wire in [
            serde_json::json!({"type": "completeJob"}),
            serde_json::json!({"type": "failJob", "retries": 2}),
            serde_json::json!({"type": "throwError", "errorCode": "ERR"}),
            serde_json::json!({"type": "updateJobRetries", "retries": 2}),
            serde_json::json!({"type": "updateJobTimeout", "timeout": 1000}),
            serde_json::json!({"type": "updateJob", "retries": 2}),
        ] {
            wire["corr"] = serde_json::json!(1);
            wire["jobKey"] = serde_json::json!("42");

            // Canonical name alone: deserializes into the distinct `jobLeaseToken`
            // field and round-trips under that spelling (the legacy field stays
            // absent — the handler, not serde, projects it onto the lease fence).
            let mut canonical = wire.clone();
            canonical["jobLeaseToken"] = serde_json::json!("opaque:not-a-number");
            let frame: ClientFrame = serde_json::from_value(canonical).unwrap();
            let decoded = serde_json::to_value(frame).unwrap();
            assert_eq!(
                decoded["jobLeaseToken"], "opaque:not-a-number",
                "{}: canonical jobLeaseToken must survive the frame",
                wire["type"]
            );
            assert!(
                decoded.get("leaseToken").is_none(),
                "{}: legacy field stays absent when only the canonical name is sent",
                wire["type"]
            );

            // A dual-sent equal pair must NOT be rejected as a duplicate field
            // (the exact regression a `serde(alias)` would introduce); both
            // spellings survive for the handler to reconcile.
            let mut pair = wire.clone();
            pair["leaseToken"] = serde_json::json!("opaque:not-a-number");
            pair["jobLeaseToken"] = serde_json::json!("opaque:not-a-number");
            let frame: ClientFrame = serde_json::from_value(pair).expect(
                "an equal jobLeaseToken/leaseToken pair must deserialize, not be \
                 rejected as a duplicate field",
            );
            let decoded = serde_json::to_value(frame).unwrap();
            assert_eq!(decoded["leaseToken"], "opaque:not-a-number");
            assert_eq!(decoded["jobLeaseToken"], "opaque:not-a-number");
        }
    }
}

/// `serde` `skip_serializing_if` predicate: omit a `bool` field when it is `false`.
fn is_false(b: &bool) -> bool {
    !*b
}

/// The [`ClientFrame::InstallDeploymentIntoPartition`] format of an
/// unstaged (single-batch) install (#2284).
pub const INSTALL_INTO_PARTITION_VERSION: u32 = 1;
/// The [`ClientFrame::InstallDeploymentIntoPartition`] format of a STAGED
/// install batch (#2387): a peer predating staged publication refuses it
/// (unknown version) instead of ignoring the stage and publishing the batch
/// at once.
pub const INSTALL_INTO_PARTITION_VERSION_STAGED: u32 = 2;
/// The [`ClientFrame::InstallDeploymentIntoPartition`] format of a
/// MARKER-PUBLISHED staged batch (#2423): a peer predating the commit marker
/// refuses it (unknown version).
pub const INSTALL_INTO_PARTITION_VERSION_MARKED: u32 = 3;
/// The [`ClientFrame::InstallDeploymentIntoPartition`] format of a batch
/// carrying a record FRAGMENT (#2420): a peer predating fragmentation would
/// drop the fragment and stage an empty batch, so it refuses the frame
/// (unknown version) instead.
pub const INSTALL_INTO_PARTITION_VERSION_FRAGMENT: u32 = 4;

/// The frame version an install batch at `stage` is sent under (#2387): the
/// single derivation used both by the sender and by the receiver's check,
/// so the two cannot drift. A receiver refuses a frame whose version
/// disagrees with its stage.
pub fn install_into_partition_version_for(
    stage: nanobpmn_engine_core::InstallStage,
    fragment: Option<&nanobpmn_engine_core::InstallFragment>,
) -> u32 {
    if fragment.is_some() {
        INSTALL_INTO_PARTITION_VERSION_FRAGMENT
    } else if stage.is_publish() {
        INSTALL_INTO_PARTITION_VERSION
    } else if stage.is_marked() {
        INSTALL_INTO_PARTITION_VERSION_MARKED
    } else {
        INSTALL_INTO_PARTITION_VERSION_STAGED
    }
}

/// Tenant-scoping strategy of a job subscription — the REST
/// `TenantFilterEnum` of `JobActivationRequest` (#2620).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TenantFilter {
    /// Use the tenant ids carried on the frame.
    Provided,
    /// Use the tenants assigned to the authenticated principal.
    Assigned,
}

/// Whether a job subscription scoped by `tenant_ids` / `filter` receives jobs
/// owned by `job_tenant` (#2620), with REST `activateJobs` semantics:
/// `PROVIDED` (the default) admits the listed tenants, or only `default_tenant`
/// when the list is absent or empty; `ASSIGNED` admits the principal's assigned
/// tenants. `assigned` is that membership set when tenant checks are enforced
/// for the subscriber (`Some`, possibly empty: no membership admits nothing),
/// or `None` when they are not, in which case `ASSIGNED` is exactly
/// `default_tenant`.
pub fn tenant_scope_admits(
    tenant_ids: Option<&[String]>,
    filter: Option<TenantFilter>,
    assigned: Option<&[String]>,
    default_tenant: &str,
    job_tenant: &str,
) -> bool {
    match (
        filter.unwrap_or(TenantFilter::Provided),
        tenant_ids,
        assigned,
    ) {
        (TenantFilter::Provided, Some(ids), _) if !ids.is_empty() => {
            ids.iter().any(|t| t == job_tenant)
        }
        (TenantFilter::Assigned, _, Some(members)) => members.iter().any(|t| t == job_tenant),
        _ => job_tenant == default_tenant,
    }
}

/// Keeps a present field as its raw JSON, `null` included: absent is `None`,
/// any present value (even `null` or a wrongly-typed one) is `Some`. The frame
/// decoder never type-checks these fields — a typing failure there would lose
/// the frame's `corr` and leave the client's request pending — so the REST
/// decoder validates them and answers a correlated 400, exactly as REST does
/// (#2619).
fn present_raw<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

/// The REST `createProcessInstance` (`ProcessInstanceCreationInstruction`)
/// fields a `createInstance` frame carries beyond the stream fast-path ones
/// (#2619). A frame that sets any of them is decoded as the REST request and
/// applied through the REST create path, so FALCON and REST share one
/// behaviour; a frame that sets none keeps the stream fast path.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateInstanceRestFields {
    /// Business id of the new instance (REST `businessId`).
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<String>>")]
    pub business_id: Option<Value>,
    /// Caller operation reference stamped on every produced record (REST
    /// `operationReference`).
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<i64>>")]
    pub operation_reference: Option<Value>,
    /// Definition version for a by-id create (REST `processDefinitionVersion`).
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<i32>>")]
    pub process_definition_version: Option<Value>,
    /// Definition version tag (REST `processDefinitionVersionTag`).
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<String>>")]
    pub process_definition_version_tag: Option<Value>,
    /// Instance tags (REST `tags`).
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<Vec<String>>>")]
    pub tags: Option<Value>,
    /// Tenant of the new instance (REST `tenantId`).
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<String>>")]
    pub tenant_id: Option<Value>,
    /// REST `startInstructions`, passed to the REST decoder verbatim.
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<Vec<Value>>>")]
    pub start_instructions: Option<Value>,
    /// REST `runtimeInstructions`, passed to the REST decoder verbatim.
    #[serde(
        default,
        deserialize_with = "present_raw",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<Option<Vec<Value>>>")]
    pub runtime_instructions: Option<Value>,
}

impl CreateInstanceRestFields {
    /// Whether no REST-only field is set (the stream fast path applies).
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// How far a partition's projecting member has projected it (#4517), in
/// [`ClientFrame::RetirementWatermark`]: every instance ended by the Raft entry
/// at `index` or an earlier one is in the read model. The other fields name the
/// log the sender's member follows, so a receiver on another log can tell that
/// `index` does not count its own entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedThrough {
    pub index: u64,
    pub term: u64,
    pub leader: u64,
    /// The promotion that formed the log. A repeated self-promotion restarts
    /// terms and indices under the same leader, so `term` and `leader` alone do
    /// not name a log. A mark without it covers nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<PromotionLineage>,
    /// The name `lineage`'s log had before a leadership hand-off gave it to
    /// its promoter (#4734). A replica that took no part in the hand-off still
    /// knows the log by it. Additive: absent without a hand-off, and from an
    /// older node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continues: Option<PromotionLineage>,
}

/// The leader-durable promotion a partition's Raft log belongs to: the
/// [`ClientFrame::Promote`] `epoch` and the node promoted at it. Both are 0 for
/// a partition that was never promoted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PromotionLineage {
    pub epoch: u64,
    pub promoter: u64,
}

/// Node `candidate` is about to promote itself for `partition` (#4684).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LineageSeal {
    pub partition: u64,
    pub candidate: u32,
}

/// Client → server frames.
///
/// `Serialize` is derived so a node can act as a falcon *client* to its
/// cluster peers (the intra-cluster forwarding uplink), speaking the same wire
/// protocol it serves.
#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ClientFrame {
    /// Opt into job push for a type, granting an initial credit batch.
    #[serde(rename_all = "camelCase")]
    Subscribe {
        job_type: String,
        #[serde(default)]
        with_lease: bool,
        #[serde(default)]
        job_credits: i64,
        #[serde(default)]
        fetch_variable: Option<Vec<String>>,
        #[serde(default)]
        timeout: Option<u64>,
        #[serde(default)]
        worker: Option<String>,
        /// Tenants whose jobs this subscription receives (REST
        /// `JobActivationRequest.tenantIds`, #2620). Absent or empty means the
        /// default tenant. Read only under [`TenantFilter::Provided`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_ids: Option<Vec<String>>,
        /// Tenant-scoping strategy (REST `JobActivationRequest.tenantFilter`,
        /// #2620). Absent means [`TenantFilter::Provided`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_filter: Option<TenantFilter>,
    },
    /// Replenish job-push demand for a type.
    #[serde(rename_all = "camelCase")]
    JobCredits {
        job_type: String,
        n: i64,
    },
    /// Start a process instance (consumes one submission credit).
    #[serde(rename_all = "camelCase")]
    CreateInstance {
        corr: u64,
        #[serde(default)]
        process_definition_id: Option<String>,
        #[serde(default)]
        process_definition_key: Option<String>,
        #[serde(default)]
        variables: Option<Map<String, Value>>,
        #[serde(default)]
        await_completion: Option<bool>,
        #[serde(default)]
        fetch_variables: Option<Vec<String>>,
        #[serde(default)]
        request_timeout: Option<i64>,
        /// The remaining REST `createProcessInstance` fields (#2619).
        #[serde(flatten)]
        rest: CreateInstanceRestFields,
    },
    /// Complete an activated job (unmetered drain).
    #[serde(rename_all = "camelCase")]
    CompleteJob {
        corr: u64,
        job_key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_token: Option<String>,
        /// Canonical Camunda 8.10 spelling of the lease token (#1283). Kept as a
        /// distinct field from the legacy `leaseToken` (not a `serde` alias) so the
        /// handler can reconcile the two exactly as the REST boundary does: accept a
        /// dual-sent equal pair, reject a conflicting pair, and count legacy-name use
        /// for the migration metric. `skip_serializing_if` keeps it off the
        /// intra-cluster peer wire, which stays on `leaseToken`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        job_lease_token: Option<String>,
        #[serde(default)]
        variables: Option<Map<String, Value>>,
        /// Optional agentic ad-hoc sub-process result (Camunda `JobResult`),
        /// forwarded to the owning peer. `None`/skipped for ordinary
        /// completions so the frame is byte-unchanged on the hot path.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "Option<Map<String, Value>>")]
        adhoc_result: Option<nanobpmn_engine_core::AdHocJobResult>,
        /// Optional user-task-listener result (Camunda `JobResult` for user-task
        /// jobs): a denial and/or corrections, forwarded to the owning peer.
        /// `None`/skipped for ordinary completions (byte-unchanged hot path).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "Option<Map<String, Value>>")]
        task_result: Option<nanobpmn_engine_core::TaskListenerJobResult>,
        /// Camunda 8.10 `businessId` to assign to the job's root process
        /// instance on completion. `None`/skipped for ordinary completions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        business_id: Option<String>,
    },
    /// Fail an activated job (unmetered drain).
    #[serde(rename_all = "camelCase")]
    FailJob {
        corr: u64,
        job_key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_token: Option<String>,
        /// Canonical Camunda 8.10 spelling of the lease token (#1283). Kept as a
        /// distinct field from the legacy `leaseToken` (not a `serde` alias) so the
        /// handler can reconcile the two exactly as the REST boundary does: accept a
        /// dual-sent equal pair, reject a conflicting pair, and count legacy-name use
        /// for the migration metric. `skip_serializing_if` keeps it off the
        /// intra-cluster peer wire, which stays on `leaseToken`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        job_lease_token: Option<String>,
        #[serde(default)]
        retries: Option<i32>,
        #[serde(default)]
        error_message: Option<String>,
        /// Camunda 8 v2 `retryBackOff` in ms (#933): the job is not
        /// re-activatable before now + this. Absent/`0`/negative = immediately.
        /// Skipped when absent so backoff-less frames stay byte-identical.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_back_off: Option<i64>,
        /// Variables instantiated at the local scope of the job's element
        /// instance (Camunda `JobFailRequest.variables`, #2614), forwarded to
        /// the owning peer. `None`/skipped for a bare failure (byte-unchanged
        /// hot path).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        variables: Option<Map<String, Value>>,
    },
    /// Throw a BPMN error from an activated job (unmetered drain).
    #[serde(rename_all = "camelCase")]
    ThrowError {
        corr: u64,
        job_key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_token: Option<String>,
        /// Canonical Camunda 8.10 spelling of the lease token (#1283). Kept as a
        /// distinct field from the legacy `leaseToken` (not a `serde` alias) so the
        /// handler can reconcile the two exactly as the REST boundary does: accept a
        /// dual-sent equal pair, reject a conflicting pair, and count legacy-name use
        /// for the migration metric. `skip_serializing_if` keeps it off the
        /// intra-cluster peer wire, which stays on `leaseToken`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        job_lease_token: Option<String>,
        error_code: String,
        #[serde(default)]
        error_message: Option<String>,
        /// Variables instantiated at the local scope of the error catch event
        /// (Camunda `JobErrorRequest.variables`), forwarded to the owning peer.
        /// `None`/skipped for a bare error-throw (byte-unchanged hot path).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        variables: Option<Map<String, Value>>,
    },
    /// Re-subscribe to completion of an already-created instance. Used for
    /// recovery: a client that persisted the `processInstanceKey` from an earlier
    /// `CreateInstance` `CommandResult` can, after a reconnect, re-request the
    /// terminal outcome over the new socket. Resolves immediately if the instance
    /// is already terminal (the read model is durable history), so it doubles as a
    /// poll. Answered by an `InstanceCompleted` correlated by `corr`.
    #[serde(rename_all = "camelCase")]
    AwaitInstance {
        corr: u64,
        process_instance_key: String,
        #[serde(default)]
        fetch_variables: Option<Vec<String>>,
        #[serde(default)]
        request_timeout: Option<i64>,
    },
    Heartbeat,
    /// **Intra-cluster only.** A non-deployment-partition gateway forwards a
    /// client's deploy to the partition-0 owner (the deploy authority), which
    /// processes it durably and broadcasts the result to every peer. Answered by
    /// a `corr`-correlated `CommandResult` carrying the deployment JSON (200) or
    /// an error (4xx). See the centralized cluster-deployment model.
    #[serde(rename_all = "camelCase")]
    Deploy {
        corr: u64,
        /// `(resourceName, bpmnXml)` pairs, exactly as received over HTTP.
        resources: Vec<(String, String)>,
        #[serde(default)]
        tenant_id: Option<String>,
    },
    /// **Intra-cluster only.** The deployment-partition owner broadcasts an
    /// already-minted deployment (its `ProcessDeployed` events) to a peer, which
    /// durably installs the definition(s) on its owned partitions without minting
    /// new keys or arming start subscriptions (those stay solely on the
    /// deployment partition). Answered by a `CommandResult` once the install is
    /// committed.
    #[serde(rename_all = "camelCase")]
    InstallDeployment {
        corr: u64,
        #[schemars(with = "serde_json::Value")]
        events: Vec<Event>,
        /// The deploying request's `operationReference` (#1556 step 4, #1600):
        /// the peer stamps it on the durable copies of the deployment records
        /// it journals. Additive: a frame from a peer predating the field
        /// decodes as `None` (the legacy unreferenced behaviour).
        #[serde(default)]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** Under Raft (#2284): asks the receiver, which
    /// must lead `partition`, to propose `events` into that partition's OWN
    /// Raft log as a `Command::InstallDeployment` and answer 200 once it is
    /// committed and applied there. Never an out-of-log install.
    ///
    /// A DISTINCT frame type, not a field on [`ClientFrame::InstallDeployment`]:
    /// a peer predating #2284 cannot decode the `installDeploymentIntoPartition`
    /// tag, so it rejects the frame instead of mistaking it for a legacy
    /// broadcast install it would acknowledge without proposing anything. The
    /// `version` is the explicit upgrade boundary: a receiver answers 400 for
    /// any version other than [`INSTALL_INTO_PARTITION_VERSION`] (fail closed),
    /// never guessing its semantics. No capability gate or latch.
    #[serde(rename_all = "camelCase")]
    InstallDeploymentIntoPartition {
        corr: u64,
        version: u32,
        partition: u64,
        #[schemars(with = "serde_json::Value")]
        events: Vec<Event>,
        /// Where this batch sits in a staged install unit (#2387). Additive:
        /// absent decodes as `Publish` and is omitted when `Publish`; a
        /// staged batch is sent under
        /// [`INSTALL_INTO_PARTITION_VERSION_STAGED`].
        #[serde(default, skip_serializing_if = "InstallStage::is_publish")]
        #[schemars(with = "serde_json::Value")]
        stage: InstallStage,
        /// A slice of one near-limit record's JSON (#2420). Additive:
        /// absent decodes as `None`; a batch carrying one is sent under
        /// [`INSTALL_INTO_PARTITION_VERSION_FRAGMENT`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "Option<serde_json::Value>")]
        fragment: Option<nanobpmn_engine_core::InstallFragment>,
    },
    /// **Intra-cluster only.** One slice of an [`ClientFrame::InstallDeployment`]
    /// too large for one cluster WebSocket frame (#3166): the identity
    /// whole-state sync travels as ONE `IdentityChanged` record, which no
    /// event batching can split. The sender serializes the install's event
    /// vector to JSON and cuts it into slices ([`install_transfer`]); the
    /// receiver appends slice `seq` of `transfer` (strictly in order, from
    /// `seq` 0) and, on the `last` one, decodes the whole vector and installs
    /// it exactly like `InstallDeployment`, atomically. Nothing is installed
    /// before the last slice, so an interrupted transfer leaves no partial
    /// state; a retry starts a fresh `transfer`. A distinct frame type, sent
    /// only to a peer advertising
    /// [`cluster_join::FEATURE_INSTALL_DEPLOYMENT_TRANSFER`]: an older peer
    /// cannot decode the tag and rejects it rather than acknowledging it.
    #[serde(rename_all = "camelCase")]
    InstallDeploymentSlice {
        corr: u64,
        /// The transfer's id, fresh per attempt.
        transfer: u64,
        /// The slice's position in its transfer, from 0.
        seq: u64,
        /// A slice of the event vector's serialized JSON, cut on a char
        /// boundary.
        bytes: String,
        /// Whether this slice completes the transfer.
        #[serde(default)]
        last: bool,
        /// As on [`ClientFrame::InstallDeployment`]; read from the last slice.
        #[serde(default)]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway fans a published message out to this peer
    /// so it correlates the message against the subscriptions on *its* owned
    /// partitions (open message subscriptions are spread across the cluster with
    /// their instances; message-start subscriptions live solely on the
    /// partition-0 owner). Local-only: the peer correlates across its own
    /// partitions and does **not** re-forward, so there is no fan-out loop.
    /// Answered by a `CommandResult` carrying `{messageKey, correlatedInstanceKey}`.
    #[serde(rename_all = "camelCase")]
    PublishMessage {
        corr: u64,
        name: String,
        #[serde(default)]
        correlation_key: String,
        #[serde(default)]
        variables: Option<Map<String, Value>>,
        /// The message's `businessId`, stamped on a message-start-created
        /// instance. Defaulted: a frame from a peer predating it decodes as
        /// `None`.
        #[serde(default)]
        business_id: Option<String>,
        /// When set, the peer applies the publish on ONLY these partitions (the
        /// ones the fan-out has not yet delivered); when `None` (a frame from a
        /// peer predating this field) it applies every locally led target
        /// partition — the legacy behaviour. The gateway scopes each send so a
        /// partition already committed by one node is never re-evaluated on
        /// another: without it, a leadership move between fan-out sends (or a
        /// retry) can commit the same partition twice and start duplicate
        /// instances for one request (#1307).
        #[serde(default)]
        only_partitions: Option<Vec<u64>>,
        /// The publishing request's `operationReference` (#1556 step 4, #1600):
        /// stamped on every record the publish produces on THIS node's
        /// partitions, and carried onward on any routed follow-ups they emit.
        /// Additive: a frame from a peer predating the field decodes as `None`
        /// (the legacy unreferenced behaviour).
        #[serde(default)]
        operation_reference: Option<i64>,
        /// The publication's message key, already minted by the gateway or an
        /// earlier fan-out send (#1434): the peer reuses it on every partition
        /// it applies, so the whole publication shares the key the client
        /// received. A decimal string like every other key on the wire.
        /// Additive: `None` (a frame from a peer predating the field, or a
        /// first send with no key yet) mints a fresh key on the peer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_key: Option<String>,
        /// The publication's Zeebe time-to-live in ms (#1943): a positive
        /// value buffers an unmatched message on the hash partition. Additive:
        /// absent (a legacy frame, or no TTL) is `None` — never buffer — and an
        /// unset value is not serialized, so the legacy wire shape is
        /// unchanged. Only sent to a peer advertising
        /// [`cluster_join::FEATURE_PEER_PUBLISH_BUFFERING`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        time_to_live: Option<u64>,
        /// The publication's Zeebe `messageId` (#1943): a duplicate of a
        /// still-buffered message is rejected 409. Additive like `timeToLive`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        /// The publication's absolute expiry (engine clock, ms) on a resumed
        /// partition-0 delivery (#1943 review): the peer's partition 0 neither
        /// correlates nor starts an instance at or past it. Additive like
        /// `timeToLive`; absent = no externally fixed deadline.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline: Option<u64>,
        /// A synchronous `POST /messages/correlation` (#3454): the peer
        /// authorizes it against the matched process, not `MESSAGE:CREATE`.
        /// Additive: absent (a legacy frame, or a publication) is `false`,
        /// and `false` is not serialized. Only sent to a peer advertising
        /// [`cluster_join::FEATURE_MESSAGE_CORRELATION_AUTHZ`].
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        synchronous_correlation: bool,
    },
    /// **Intra-cluster only.** A gateway fans a broadcast signal out to this
    /// peer (#2168) so it correlates the signal against the open signal
    /// subscriptions on the partitions it leads. Signal subscriptions live on
    /// each waiting instance's partition, so a broadcast must reach EVERY
    /// partition. Local-only: the peer applies on its own led partitions and
    /// does **not** re-forward, so there is no fan-out loop. Answered by a
    /// `CommandResult` carrying `{signalKey, appliedPartitions,
    /// failedPartitions, ownsFailedPartitions}`; an older peer omits the last.
    ///
    /// Mixed-version: a peer predating this frame cannot decode it; the
    /// broadcast REST endpoint answered 501 before, so the upgrade boundary is
    /// the single cluster upgrade that introduces it (no capability latch).
    #[serde(rename_all = "camelCase")]
    BroadcastSignal {
        corr: u64,
        signal_name: String,
        #[serde(default)]
        variables: Option<Map<String, Value>>,
        /// The partitions the peer applies on: the ones the fan-out has not
        /// yet delivered, so a partition committed by one node is never
        /// re-applied by another after a leadership move (as `PublishMessage`'s
        /// `onlyPartitions`, #1307).
        #[serde(default)]
        only_partitions: Vec<u64>,
        /// The broadcasting request's `operationReference`, stamped on every
        /// record the broadcast produces on the peer's partitions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
        /// The broadcast's signal key, already minted by the gateway or an
        /// earlier fan-out send: the peer reuses it on every partition it
        /// applies, so the whole broadcast shares the key the client received.
        /// A decimal string like every other key on the wire. `None` (a first
        /// send with no key yet) mints a fresh key on the peer.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal_key: Option<String>,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key process-instance
    /// cancellation to the peer that owns the instance's partition. Answered by a
    /// `CommandResult` (204 on success, 404 unknown instance, 4xx/5xx otherwise).
    #[serde(rename_all = "camelCase")]
    CancelInstance {
        corr: u64,
        instance_key: String,
        /// The REST request's `operationReference` (#1606), stamped on every
        /// record the owner journals. Additive and serde-defaulted so a frame
        /// from an older peer still decodes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key process-instance
    /// suspension to the peer that owns the instance's partition. Answered by a
    /// `CommandResult` (204 on success, 400 illegal transition from a terminal
    /// state, 404 unknown instance, 5xx otherwise).
    #[serde(rename_all = "camelCase")]
    SuspendInstance {
        corr: u64,
        instance_key: String,
        /// The REST request's `operationReference` (#1606), stamped on every
        /// record the owner journals. Additive and serde-defaulted so a frame
        /// from an older peer still decodes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key process-instance
    /// history deletion (#1948) to the instance's leader. Answered by a
    /// `CommandResult` (204 on success, 404 unknown instance, 409 live
    /// instance, 5xx otherwise). Only sent once every peer advertises
    /// `FEATURE_PROCESS_INSTANCE_HISTORY_DELETION`, so an older peer never
    /// receives a variant it cannot decode.
    #[serde(rename_all = "camelCase")]
    DeleteInstanceHistory {
        corr: u64,
        instance_key: String,
        /// The REST request's `operationReference` (#1606).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway forwards a decision-instance deletion
    /// (#2478) to the Raft leader of the partition that owns the evaluation,
    /// with the owning `instance_key` (`0` for a standalone evaluation) it
    /// resolved from its read model — or an empty `instance_key` when the
    /// gateway holds no row of the evaluation, sent to the partition's static
    /// owner, which resolves it from its own read model. Answered by a `CommandResult` (204 on
    /// success, 5xx otherwise). Only sent to a leader advertising
    /// `FEATURE_DECISION_INSTANCE_DELETION_FORWARD`, so an older peer never
    /// receives a variant it cannot decode (ADR 0066).
    #[serde(rename_all = "camelCase")]
    DeleteDecisionInstance {
        corr: u64,
        decision_evaluation_key: String,
        instance_key: String,
        /// The REST request's `operationReference` (#1606).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
        /// #3140: the receiver must resolve the evaluation from its OWN read
        /// model only and answer 404 on a miss, never fan the deletion out to
        /// its peers again — set by a gateway's archive-aware holder
        /// discovery so two rowless nodes cannot ping-pong the frame. Absent
        /// (`false`) from an older gateway, which never fans out.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        no_fan_out: bool,
    },
    /// **Intra-cluster only.** A gateway that leads no Raft partition (a
    /// non-voting observer, ADR 0072, or a voter that currently leads
    /// nothing) forwards an instance-less create command — a standalone
    /// decision evaluation (`Command::EvaluateDecision`) or a conditional
    /// start evaluation (`Command::EvaluateConditionalStartEvents`) — to a
    /// partition leader (#3680), which proposes it on a partition it leads,
    /// routes its follow-ups and answers. Answered by a `CommandResult`: 200
    /// with the JSON array of the journaled `Event`s, or 400/404/503/5xx
    /// with the detail string. Any other command is refused with 400. Only
    /// sent to a leader advertising `FEATURE_INSTANCE_LESS_CREATE_FORWARD`,
    /// so an older peer never receives a variant it cannot decode (ADR 0066).
    #[serde(rename_all = "camelCase")]
    ForwardInstanceLessCreate {
        corr: u64,
        #[schemars(with = "serde_json::Value")]
        command: nanobpmn_engine_core::Command,
        /// The forwarding gateway's peer-link receive limit in bytes (#3690
        /// review): the owner slices the committed reply to the smaller of
        /// this and its own limit, so it fits both ends of the link.
        /// `#[serde(default)]` keeps older peers' frames decoding (`None`:
        /// the owner's own limit only).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_reply_bytes: Option<u64>,
        /// The gateway's id for this evaluation (#3692). A leader advertising
        /// `FEATURE_INSTANCE_LESS_CREATE_DEDUPE` applies one id at most once
        /// and keeps its outcome, so a duplicate frame answers the first
        /// outcome. Absent from an older gateway: no dedupe.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        forward_id: Option<String>,
        /// A gateway recovering the outcome of `forward_id` after a post-send
        /// transport failure (#3692): the leader answers the recorded
        /// outcome and never applies the command; an id it has no record of
        /// is answered as a 500 unknown outcome.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        recover_only: bool,
    },
    /// **Intra-cluster only.** A gateway that does not own the deploy partition
    /// (partition 0) forwards a process-definition suspend (`suspended = true`)
    /// or resume (#2177, #2179) to its owner, which applies it like a
    /// deployment and fans it out. Answered by a `CommandResult`: 200 with a
    /// JSON array of [`DefinitionSuspensionOutcome`]s, or 400/404/503/5xx with
    /// the detail string. Only sent to an owner advertising
    /// `FEATURE_PROCESS_DEFINITION_SUSPENSION_FORWARD`, so an older peer never
    /// receives a variant it cannot decode (ADR 0066).
    #[serde(rename_all = "camelCase")]
    SetProcessDefinitionSuspension {
        corr: u64,
        selection: DefinitionSelection,
        suspended: bool,
    },
    /// **Intra-cluster only.** A gateway asks a peer for the keys of the
    /// process instances its read model projects (its own partitions) that
    /// belong to one of `process_definition_keys` and are in the state a
    /// definition suspend/resume with `includeProcessInstances` changes:
    /// `SUSPENDED` when `suspended`, else `ACTIVE` (#2205). The gateway unions
    /// every node's answer before it creates the batch, so instances on remote
    /// partitions are not silently left unchanged. Answered by a
    /// `CommandResult`: 200 with a JSON array of instance keys. Only sent to a
    /// peer advertising `FEATURE_DEFINITION_INSTANCE_LISTING` (ADR 0066).
    #[serde(rename_all = "camelCase")]
    ListDefinitionInstances {
        corr: u64,
        process_definition_keys: Vec<u64>,
        suspended: bool,
        /// Additive (#1954): list `TERMINATING` instances instead (takes
        /// precedence over `suspended`). Only sent by a resource deletion,
        /// which is gated on every peer advertising
        /// `FEATURE_RESOURCE_DELETION`, so every recipient understands it.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        terminating: bool,
        /// Additive (#2281): list the ENDED (`COMPLETED` or `TERMINATED`)
        /// instances instead, across the live read model AND the terminal
        /// archive (takes precedence over `terminating` and `suspended`). The
        /// peer first waits for its own read-model projection, and answers a
        /// non-200 rather than a partial list when it cannot enumerate its
        /// history completely. Only sent to a peer advertising
        /// `FEATURE_DEFINITION_HISTORY_LISTING`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ended: bool,
        /// Additive (#3374): ask for one byte-bounded page after this cursor
        /// instead of the whole key set; answered with a
        /// [`collection_page::CollectionPage`]. Only sent to a peer
        /// advertising `FEATURE_PAGED_COLLECTION`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<collection_page::CollectionPageRequest>,
    },
    /// **Intra-cluster only.** A gateway collecting the `DELETE_DECISION_INSTANCE`
    /// batch of a `deleteHistory` deletion of a decision requirements
    /// definition (#2478) asks a peer for the decision evaluation keys its read
    /// model holds (its own partitions, live store AND terminal archive) for
    /// any decision of `decision_requirements_key`. The peer first proves
    /// every partition it owns is applied through a leader-confirmed Raft
    /// position and drains its projection, and answers a non-200 rather than
    /// a partial list. Answered by a `CommandResult`: 200 with a JSON array of
    /// evaluation keys. Only sent to a peer advertising
    /// `FEATURE_DECISION_REQUIREMENTS_HISTORY_LISTING` (ADR 0066).
    #[serde(rename_all = "camelCase")]
    ListDecisionRequirementsEvaluations {
        corr: u64,
        decision_requirements_key: u64,
        /// Additive (#3374): ask for one byte-bounded page after this cursor
        /// instead of the whole key set; answered with a
        /// [`collection_page::CollectionPage`]. Only sent to a peer
        /// advertising `FEATURE_PAGED_COLLECTION`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<collection_page::CollectionPageRequest>,
    },
    /// **Intra-cluster only.** A gateway collecting a filtered
    /// `DELETE_DECISION_INSTANCE` batch (#3206 review) asks each peer for the
    /// decision evaluation keys whose decision instances match `filter` (a
    /// REST `DecisionInstanceFilter` as JSON) in its read model — live store
    /// AND terminal archive — after its owned-partition Raft fence and
    /// projection barrier, answering a non-200 rather than a partial list.
    /// Answered by a `CommandResult`: 200 with a JSON array of evaluation
    /// keys. Only sent to a peer advertising `FEATURE_REST_PARITY_READS`
    /// (ADR 0066).
    #[serde(rename_all = "camelCase")]
    ListDecisionEvaluations {
        corr: u64,
        #[schemars(with = "serde_json::Map<String, Value>")]
        filter: Value,
        /// Additive (#3374): ask for one byte-bounded page after this cursor
        /// instead of the whole key set; answered with a
        /// [`collection_page::CollectionPage`]. Only sent to a peer
        /// advertising `FEATURE_PAGED_COLLECTION`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<collection_page::CollectionPageRequest>,
    },
    /// **Intra-cluster only.** A gateway answering a process-instance
    /// statistics endpoint or minting a filter-based process-instance batch
    /// (#3282) asks each peer for the facts its owned shards hold for `query`
    /// (a server-defined, tagged JSON query: a batch selection under a
    /// process-instance filter, a definition's element facts, the active
    /// instances, or the active incident errors), behind the peer's
    /// owned-partition Raft fence and projection barrier, answering a non-200
    /// rather than a partial list. Answered by a `CommandResult`: 200 with a
    /// JSON array of facts. Only sent to a peer advertising
    /// `FEATURE_CLUSTER_INSTANCE_COLLECTION` (ADR 0066).
    #[serde(rename_all = "camelCase")]
    CollectInstanceFacts {
        corr: u64,
        #[schemars(with = "serde_json::Map<String, Value>")]
        query: Value,
        /// Additive (#3411): ask for one byte-bounded page of facts after this
        /// fact-key cursor instead of the whole array; answered with a
        /// [`collection_page::FactPage`]. Only sent to a peer advertising
        /// `FEATURE_PAGED_INSTANCE_FACTS`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<collection_page::CollectionPageRequest>,
    },
    /// **Intra-cluster only.** A gateway serving `getUsageMetrics` (#3278)
    /// asks each peer for the usage-ledger totals of the partitions it owns
    /// over the inclusive window `[start_time, end_time]` (epoch ms). Answered
    /// by a `CommandResult`: 200 with the per-tenant totals as JSON
    /// (`nanobpmn_engine_core::UsageTotals`). Only sent to a peer advertising
    /// `FEATURE_USAGE_METRICS` (ADR 0066).
    #[serde(rename_all = "camelCase")]
    QueryUsageMetrics {
        corr: u64,
        start_time: u64,
        end_time: u64,
        /// The page cursor (#3357 review): the last `(tenant, assignee)` the
        /// previous page carried. `None` asks for the first page, which alone
        /// carries the counts; every page carries a byte-bounded slice of the
        /// assignees after the cursor, so a reply always fits the transport.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        assignee_after: Option<(String, String)>,
        /// The paging snapshot a continuation belongs to (#3357 review): the
        /// `snapshot` id the first page's reply carried. A continuation whose
        /// snapshot the peer no longer holds is refused (409), never answered
        /// from a different snapshot.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot: Option<u64>,
    },
    /// **Intra-cluster only.** A gateway that does not own the deploy partition
    /// (partition 0) forwards a resource deletion (#1954) to its owner, which
    /// applies `Command::DeleteResource` like a deployment and fans the
    /// `ResourceDeleted` event out. Answered by a `CommandResult`: 200 with the
    /// deleted resource's `DeletedResourceKind` as JSON, or 404/409/503/5xx
    /// with the detail string. Only sent while every peer advertises
    /// `FEATURE_RESOURCE_DELETION` (ADR 0066).
    #[serde(rename_all = "camelCase")]
    DeleteResource {
        corr: u64,
        resource_key: u64,
        /// The REST request's `operationReference`, stamped on every record
        /// the owner journals and on the `ResourceDeleted` fan-out. Additive
        /// and serde-defaulted so a frame from an older peer still decodes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
        /// The REST request's `deleteHistory`, so the owner re-validates the
        /// resource kind (a DRD rejects) before mutating. Additive and
        /// serde-defaulted: an older peer's frame decodes as `false`.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        delete_history: bool,
        /// The gateway asks for the owner's `deleteHistory` cleanup
        /// disposition (#3476): the 200 body is then
        /// `{"kind": .., "historyCleanupDeferred": bool}` instead of the bare
        /// kind. Additive and serde-defaulted: an older gateway's frame
        /// decodes as `false` (bare kind reply), and an older owner ignores
        /// the flag and answers the bare kind, which the gateway accepts.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        history_disposition: bool,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key process-instance
    /// resumption to the peer that owns the instance's partition. Answered by a
    /// `CommandResult` (204 on success, 400 illegal transition from a terminal
    /// state, 404 unknown instance, 5xx otherwise).
    #[serde(rename_all = "camelCase")]
    ResumeInstance {
        corr: u64,
        instance_key: String,
        /// The REST request's `operationReference` (#1606), stamped on every
        /// record the owner journals. Additive and serde-defaulted so a frame
        /// from an older peer still decodes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key process-instance
    /// migration to the peer that owns the instance's partition. Answered by a
    /// `CommandResult` (204 on success, 400 invalid mapping, 404 unknown
    /// instance/target, 409 rejected migration, 5xx otherwise).
    #[serde(rename_all = "camelCase")]
    MigrateInstance {
        corr: u64,
        instance_key: String,
        target_process_definition_key: String,
        mapping_instructions: Vec<(String, String)>,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key process-instance
    /// modification to the peer that owns the instance's partition. Answered by
    /// a `CommandResult` (204 on success, 400 invalid instruction, 404 unknown
    /// instance, 409 instance not active, 5xx otherwise).
    #[serde(rename_all = "camelCase")]
    ModifyInstance {
        corr: u64,
        instance_key: String,
        instructions: ModifyInstanceInstructions,
    },
    /// **Intra-cluster only.** Routes a cross-partition subscription follow-up
    /// (a `MessageSubscriptionOpening` opening a canonical subscription on its
    /// `hash(correlationKey)` partition, or a `RemoteMessageCorrelation` advancing
    /// a parked token on its instance's partition) to the node owning the target
    /// partition. The owner applies the corresponding routed command on its own
    /// engine and drives its own pump for any further follow-ups (which may route
    /// on again), so there is no central fan-out. Answered by a `CommandResult`
    /// (200) once applied + durable.
    #[serde(rename_all = "camelCase")]
    RouteSubscription {
        corr: u64,
        #[schemars(with = "serde_json::Value")]
        event: Event,
        /// The `operationReference` of the request whose records produced this
        /// follow-up (#1556 step 4, #1600): stamped on every record the routed
        /// command produces here, and carried onward on any follow-ups THEY
        /// route. Additive: a frame from a peer predating the field decodes as
        /// `None` (the legacy unreferenced behaviour).
        #[serde(default)]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** Cluster-wide publication gate (#1845): before a
    /// gateway applies a publish for `(name, correlationKey)`, it asks every
    /// peer to wait — bounded by `deadlineMs` — until no subscription open for
    /// that key is pending in the peer's node-local publication gate (a create
    /// the peer answered early, whose detached owner is still routing the
    /// open). Local-only: the peer consults its own gate and never re-forwards.
    /// Answered by a `CommandResult` (200) whose body is
    /// `{"outcome": "clear" | "released" | "failed" | "timedOut"}`. Sent only
    /// to peers advertising
    /// [`cluster_join::FEATURE_CLUSTER_PUBLICATION_GATE`].
    #[serde(rename_all = "camelCase")]
    AwaitPendingOpens {
        corr: u64,
        name: String,
        #[serde(default)]
        correlation_key: String,
        deadline_ms: u64,
    },
    /// **Intra-cluster only.** Follower read index (#3529): asks the peer for
    /// a linearizable read index of Raft partition `partition`, which it
    /// answers only while it leads the partition AND a quorum round-trip
    /// confirms a live majority, bounded by `deadlineMs`. Local-only: the peer
    /// never re-forwards. Answered by a `CommandResult`: 200 with body
    /// `{"readIndex": <u64 or null>}` (`null` while nothing is committed) when confirmed, 503
    /// otherwise. The asker (a follower) then waits until it has applied
    /// through `readIndex`, which proves its state machine holds every entry
    /// committed before the request. Sent only to peers advertising
    /// [`cluster_join::FEATURE_RAFT_READ_INDEX`].
    #[serde(rename_all = "camelCase")]
    RaftReadIndex {
        corr: u64,
        partition: u64,
        deadline_ms: u64,
    },
    /// **Intra-cluster only.** A request about partition read models (#4603):
    /// a chunk of a copy of a complete read model, a client read this node
    /// cannot answer, or what correlations were consumed under (#5302, only to
    /// peers advertising [`cluster_join::FEATURE_CORRELATION_DEFINITIONS`]).
    /// Local-only: the peer never forwards it. Answered by a
    /// `CommandResult`; the gateway defines both bodies. Sent only to peers
    /// advertising [`cluster_join::FEATURE_READ_MODEL_PEER`].
    #[serde(rename_all = "camelCase")]
    ReadModelPeer {
        corr: u64,
        request: Value,
        /// The asking node's peer-link receive limit: a larger answer arrives
        /// as [`ServerFrame::CommandResultSlice`]s that each fit it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_reply_bytes: Option<u64>,
    },
    /// **Intra-cluster only.** Asks the peer how much of each partition it
    /// replicates it holds (#4684), so a leader-durable node never leads from
    /// an empty or older history. Local-only. Answered by a `CommandResult`
    /// 200 with a JSON report. Sent only to peers advertising
    /// [`cluster_join::FEATURE_REPLICA_LINEAGE`].
    #[serde(rename_all = "camelCase")]
    ReplicaLineage {
        corr: u64,
        /// Before it answers, the peer stops taking replication for this
        /// partition, so what it reports is final for the asking promotion.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seal: Option<LineageSeal>,
    },
    /// **Intra-cluster only.** Asks the peer for the role and health of its own
    /// replicas (#4888), for this node's `GET /v2/topology`. Answered by a
    /// `CommandResult`: 200 with a JSON report. Sent only to peers advertising
    /// [`cluster_join::FEATURE_REPLICA_STATUS`].
    ReplicaStatus {
        corr: u64,
    },
    /// **Intra-cluster only.** A request of the layout group (#4714, ADR 0076),
    /// in the format of `nano-server-raft::layout_group`. Answered by a
    /// `CommandResult`: 200 with the answer, 503 with the reason otherwise. Sent
    /// only to peers advertising [`cluster_join::FEATURE_LAYOUT_GROUP`].
    LayoutGroup {
        corr: u64,
        rpc: Value,
    },
    /// **Intra-cluster only.** Leader-quorum probe (#2863, #2925 review): asks
    /// the peer whether it currently leads Raft partition `partition` AND a
    /// quorum round-trip confirms a live majority, bounded by `deadlineMs`.
    /// Local-only: the peer never re-forwards. Answered by a `CommandResult`:
    /// 200 when confirmed, 503 otherwise. Sent only to peers advertising
    /// [`cluster_join::FEATURE_LEADER_QUORUM_PROBE`].
    #[serde(rename_all = "camelCase")]
    ConfirmLeaderQuorum {
        corr: u64,
        partition: u64,
        deadline_ms: u64,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key job-retries update to
    /// the peer that owns the job's partition. Answered by a `CommandResult`.
    #[serde(rename_all = "camelCase")]
    UpdateJobRetries {
        corr: u64,
        job_key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_token: Option<String>,
        /// Canonical Camunda 8.10 spelling of the lease token (#1283). Kept as a
        /// distinct field from the legacy `leaseToken` (not a `serde` alias) so the
        /// handler can reconcile the two exactly as the REST boundary does: accept a
        /// dual-sent equal pair, reject a conflicting pair, and count legacy-name use
        /// for the migration metric. `skip_serializing_if` keeps it off the
        /// intra-cluster peer wire, which stays on `leaseToken`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        job_lease_token: Option<String>,
        retries: i32,
        #[serde(default)]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key job lock-extension
    /// (timeout) to the peer that owns the job's partition. Answered by a
    /// `CommandResult`.
    #[serde(rename_all = "camelCase")]
    UpdateJobTimeout {
        corr: u64,
        job_key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_token: Option<String>,
        /// Canonical Camunda 8.10 spelling of the lease token (#1283). Kept as a
        /// distinct field from the legacy `leaseToken` (not a `serde` alias) so the
        /// handler can reconcile the two exactly as the REST boundary does: accept a
        /// dual-sent equal pair, reject a conflicting pair, and count legacy-name use
        /// for the migration metric. `skip_serializing_if` keeps it off the
        /// intra-cluster peer wire, which stays on `leaseToken`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        job_lease_token: Option<String>,
        timeout: i64,
        #[serde(default)]
        operation_reference: Option<i64>,
    },
    /// Atomically forwards all property changes and their optional lease fence.
    #[serde(rename_all = "camelCase")]
    UpdateJob {
        corr: u64,
        job_key: String,
        #[serde(default)]
        retries: Option<i32>,
        #[serde(default)]
        timeout: Option<i64>,
        /// New activation priority (#4663). A peer that does not advertise
        /// [`cluster_join::FEATURE_JOB_PRIORITY`] would ignore it, so a frame
        /// carrying it is sent only to a peer that does.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        priority: Option<i32>,
        #[serde(default)]
        operation_reference: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_token: Option<String>,
        /// Canonical Camunda 8.10 spelling of the lease token (#1283). Kept as a
        /// distinct field from the legacy `leaseToken` (not a `serde` alias) so the
        /// handler can reconcile the two exactly as the REST boundary does: accept a
        /// dual-sent equal pair, reject a conflicting pair, and count legacy-name use
        /// for the migration metric. `skip_serializing_if` keeps it off the
        /// intra-cluster peer wire, which stays on `leaseToken`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        job_lease_token: Option<String>,
    },
    /// **Intra-cluster only.** A gateway gives up an activation its worker never
    /// got (#4902); the partition's leader ends the job's lock only while exactly
    /// this activation holds it. Sent only to a peer that advertises
    /// [`cluster_join::FEATURE_JOB_ACTIVATION_RELEASE`]. Answered by a
    /// `CommandResult`.
    #[serde(rename_all = "camelCase")]
    ReleaseJobActivation {
        corr: u64,
        job_key: String,
        worker: String,
        /// When the leader granted the activation (epoch ms, its own clock).
        activated_at: u64,
        /// When the lock ends, as the gateway last knew it: no lease digest can
        /// bring this activation back after that.
        deadline: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_token: Option<String>,
    },
    /// Forwards a canonical agent CREATE or UPDATE request to its partition leader.
    #[serde(rename_all = "camelCase")]
    ForwardAgentInstance {
        corr: u64,
        #[serde(default)]
        agent_instance_key: Option<String>,
        body: Value,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key incident resolution to
    /// the peer that owns the incident's partition. Answered by a `CommandResult`.
    #[serde(rename_all = "camelCase")]
    ResolveIncident {
        corr: u64,
        incident_key: String,
        #[serde(default)]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway forwards a by-key variable merge to the
    /// peer that owns the scope's partition. Answered by a `CommandResult`.
    #[serde(rename_all = "camelCase")]
    SetVariables {
        corr: u64,
        scope_key: String,
        #[serde(default)]
        variables: Option<Map<String, Value>>,
        #[serde(default)]
        local: bool,
        /// The REST request's `operationReference` (#1606); see `CancelInstance`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
    },
    /// **Intra-cluster only.** A gateway asks a peer to activate jobs on the peer's
    /// own partitions for a worker attached to the gateway (job-stream
    /// aggregation). The peer leases the jobs under `timeout` and replies a
    /// `CommandResult` whose body is the JSON array of `ActivatedJobResult`. The
    /// peer activates locally only (its engine owns just its partitions), so there
    /// is no fan-out loop. At-least-once is preserved by the peer's lock: if the
    /// gateway dies before the worker completes, the lease expires and the job
    /// re-activates on its owner.
    #[serde(rename_all = "camelCase")]
    ActivateJobs {
        corr: u64,
        job_type: String,
        #[serde(default)]
        with_lease: bool,
        worker: String,
        max_jobs: i64,
        #[serde(default)]
        timeout: Option<u64>,
        #[serde(default)]
        fetch_variable: Option<Vec<String>>,
    },
    /// **Intra-cluster only.** A gateway forwards a `createProcessInstance` to a
    /// peer for cluster-wide create placement (the gateway round-robins creates
    /// across every partition; a partition owned by a peer is placed via this
    /// frame). The peer creates on one of *its own* partitions and does **not**
    /// re-forward (local-only, no placement loop). Answered by a `CommandResult`
    /// carrying the full `CreateProcessInstanceResult` JSON (200) or an error.
    #[serde(rename_all = "camelCase")]
    ForwardCreate {
        corr: u64,
        #[serde(default)]
        process_definition_id: Option<String>,
        #[serde(default)]
        process_definition_key: Option<String>,
        #[serde(default)]
        variables: Option<Map<String, Value>>,
        #[serde(default)]
        tags: Vec<String>,
        #[serde(default)]
        business_id: Option<String>,
        #[serde(default)]
        await_completion: bool,
        #[serde(default)]
        fetch_variables: Option<Vec<String>>,
        #[serde(default)]
        request_timeout: Option<i64>,
        /// The ingress protocol of the ORIGINAL client call on the forwarding
        /// node (`"stream"` or `"rest"`). The owner records the create under
        /// this label so `nanobpm_creates_total` reflects the client transport,
        /// counted exactly once at the committing owner — the forwarding node
        /// does not record a create it hands off. `#[serde(default)]` keeps the
        /// frame wire-compatible with peers that predate the field (a missing
        /// value is treated as `"rest"`).
        #[serde(default)]
        origin_protocol: Option<String>,
        /// The REST create instruction's `operationReference` (#1602), stamped
        /// on every record the create produces on the owner (#1556's generic
        /// propagation). `#[serde(default)]` keeps the frame wire-compatible
        /// with peers that predate the field (a missing value is `None`); the
        /// stream create protocol carries no reference and always sends `None`.
        #[serde(default)]
        operation_reference: Option<i64>,
        /// The forwarding gateway's peer-link receive limit in bytes (#3690
        /// review): the owner slices the committed reply to the smaller of
        /// this and its own limit, so it fits both ends of the link.
        /// `#[serde(default)]` keeps older peers' frames decoding (`None`:
        /// the owner's own limit only).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_reply_bytes: Option<u64>,
    },
    /// **Intra-cluster only.** A gateway forwards a GET-by-key read to the peer
    /// that owns the key's partition. Each node only projects its own partitions
    /// into its read model, so a read for a remote key must be answered by the
    /// owner. Answered by a `CommandResult` carrying the entity JSON (200) or 404.
    #[serde(rename_all = "camelCase")]
    GetByKey {
        corr: u64,
        kind: ReadKind,
        key: u64,
    },
    /// **Intra-cluster only.** A gateway forwards a user-task by-key mutation
    /// (assign / complete / unassign / update) to the peer that owns the task's
    /// partition. `payload` is the original REST request body, re-applied locally
    /// by the owner. Answered by a `CommandResult` whose status mirrors the REST
    /// outcome (204 / 404 / 409 / 500).
    #[serde(rename_all = "camelCase")]
    ForwardUserTask {
        corr: u64,
        op: UserTaskOp,
        user_task_key: String,
        #[serde(default)]
        payload: Option<Value>,
    },
    /// **Intra-cluster only.** A gateway forwards the external "activate ad-hoc
    /// activities" mutation (#614 gap 3) to the peer that owns the ad-hoc
    /// sub-process container's partition. `payload` is the original REST request
    /// body (`elements` + `cancelRemainingInstances`), re-applied locally by the
    /// owner. Answered by a `CommandResult` whose status mirrors the REST
    /// outcome (204 / 400 / 404 / 500).
    #[serde(rename_all = "camelCase")]
    ForwardAdHocActivation {
        corr: u64,
        ad_hoc_instance_key: String,
        #[serde(default)]
        payload: Option<Value>,
    },
    /// **Intra-cluster only.** Carries one serialized Raft RPC (AppendEntries /
    /// Vote / InstallSnapshot) for `partition`'s replica group to the node hosting
    /// it. Answered by a `CommandResult` whose body is the serialized
    /// `RaftRpcResponse` (200) or an error status. This is the falcon
    /// transport for per-partition Raft (stage 3 leader routing).
    Raft {
        corr: u64,
        partition: u64,
        /// The `RaftRpcRequest` serialized to a JSON string and carried verbatim,
        /// so the heavy AppendEntries / InstallSnapshot payloads (journal events +
        /// variables) are encoded once on the sender and parsed once on the
        /// receiver — never materialized into an intermediate `serde_json::Value`
        /// DOM (which, for a large variables map, would allocate a node per field).
        /// When `zip` is set the string is raw-deflate + base64 (large payloads
        /// only — see `nano_server_raft::raft_net::encode_rpc_payload`).
        rpc: String,
        /// Whether `rpc` is deflate+base64 compressed. Absent ⇒ `false` (raw JSON),
        /// so small control RPCs add no field and older raw frames still parse.
        #[serde(default, skip_serializing_if = "is_false")]
        zip: bool,
    },
    /// **Intra-cluster only.** A best-effort soft lease digest broadcast by a
    /// partition leader to its followers (leader-local activation, `digest` mode).
    /// Fire-and-forget: it carries the leader's currently-held activation leases
    /// `(jobKey, deadline)` for `partition` so that a follower, on being promoted
    /// to leader, can recover them ([`Engine::recover_lease`]) and honour each
    /// deadline before redelivering — narrowing the failover redelivery window
    /// that leader-local activation otherwise opens. It is **not** answered (no
    /// `corr`); a dropped or stale digest only costs a slightly wider window, so
    /// loss is safe by construction.
    #[serde(rename_all = "camelCase")]
    LeaseDigest {
        partition: u64,
        leases: Vec<(u64, u64)>,
        sent_at: u64,
        /// The activating worker of each lease `(jobKey, worker)`, so the
        /// promoted leader attributes a terminal job to the real worker rather
        /// than a recovery sentinel (#963). Additive: absent from a digest sent
        /// by an older node (decodes empty → recovered leases are held but
        /// unattributed) and omitted on the wire when empty.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        workers: Vec<(u64, String)>,
        /// When each lease was activated `(jobKey, epoch ms)`, so the promoted
        /// leader can end exactly that activation (#4902). Additive like
        /// `workers`: a lease without it can only time out.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        activated_at: Vec<(u64, u64)>,
    },
    /// **Intra-cluster only.** A best-effort retirement digest broadcast by a
    /// partition leader to its followers under RF>1. Carries the instance keys the
    /// leader has completed and exporter-evicted locally for `partition`. Because
    /// eviction is leader-local (it never enters the raft log), a follower replica
    /// would otherwise keep its own terminal copies resident (the RF>1 hot-state
    /// leak). On receipt the follower reaps **only** those keys that are terminal in
    /// its own applied state (`nano_server_storage::journal::Journal::retire_instances`,
    /// #1908); a key that is still live, absent, or cold on the follower is ignored,
    /// so a digest can never remove state the follower's replica still needs.
    /// Fire-and-forget (no `corr`) and idempotent: a dropped/stale digest only delays
    /// retirement, and a lagging follower reaps the key on a later digest/watermark
    /// once it has applied the completion itself.
    #[serde(rename_all = "camelCase")]
    RetirementDigest {
        partition: u64,
        keys: Vec<u64>,
    },
    /// Loss-tolerant reconciliation backstop for [`ClientFrame::RetirementDigest`]
    /// (RF>1). The partition owner broadcasts `low_water` — the smallest key still
    /// `Active` on it — every tick; on receipt a follower reaps resident replica
    /// instances below it that are **terminal in its own applied state**
    /// (`nano_server_storage::journal::Journal::retire_below`, #1908). Live, absent
    /// and cold keys are ignored, so the mark never removes state the follower still
    /// needs. Because the mark is re-sent each tick, a follower converges even when
    /// best-effort per-key frames are dropped under load. Fire-and-forget (no
    /// `corr`); a dropped/stale watermark only delays convergence by a tick.
    #[serde(rename_all = "camelCase")]
    RetirementWatermark {
        partition: u64,
        low_water: u64,
        /// Up to where the sender projected the partition into the read model
        /// (#4517). A follower keeps an ended instance until this covers it.
        /// Additive: absent from an older node, whose mark then reaps no
        /// instance the follower still holds for projection.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        projected: Option<ProjectedThrough>,
    },
    /// Leader-durable auto-recovery announcement (ADR 0003): the sender has
    /// app-promoted itself leader of `partition` at `epoch` after detecting the
    /// previous (sole-voter) leader was lost. Recipients adopt the higher epoch,
    /// rejoin the partition as a learner of the new leader (so new writes ship to
    /// them again), and a stale leader at a lower epoch steps down (fencing).
    /// Fire-and-forget (no `corr`): the promoting leader retries `add_learner`, so a
    /// dropped announcement only delays a survivor's rejoin, never correctness.
    #[serde(rename_all = "camelCase")]
    Promote {
        partition: u64,
        epoch: u64,
        leader_node: u64,
        leader_addr: String,
    },
    /// **Leadership reclaim — synchronous step-down request (new leader → survivor).**
    /// Request/response variant of [`Promote`](ClientFrame::Promote): the promoting
    /// leader waits for the recipient to adopt the epoch and rebuild as a receiver
    /// (tearing down any prior-epoch group it still leads) BEFORE the leader ships it
    /// the fresh lineage via `add_learner`. `Promote` (control lane) and the
    /// `add_learner` AppendEntries (raft lane) travel on independent sockets with no
    /// ordering, so a naive "announce then add_learner" lets the leader's fresh
    /// committed `idx-1` reach the survivor's still-live prior-epoch group and collide
    /// two committed lineages (the openraft `has_log_id` invariant, issue #228). The
    /// recipient replies with a `CommandResult` (200) once its rebuild has completed;
    /// the `corr` matches the reply back to the awaiting promoter.
    #[serde(rename_all = "camelCase")]
    PromoteSync {
        corr: u64,
        partition: u64,
        epoch: u64,
        leader_node: u64,
        leader_addr: String,
    },
    /// **Intra-cluster only.** An operator switched the runtime SLA mode on one
    /// node (via the console SLA knob); that node fans the new mode out to every
    /// peer so the whole cluster applies a single, uniform admission policy (a
    /// split — some nodes shedding to preserve latency while others keep admitting
    /// — would make client behaviour depend on which node routed the create).
    /// `mode` is the `nano_server_runtime::backpressure::SlaMode` string (`"latency"` /
    /// `"admission"`). Fire-and-forget (no `corr`): the recipient applies it
    /// locally and does **not** re-broadcast (no fan-out loop); a briefly
    /// unreachable node keeps its prior mode until the next switch or a restart
    /// (which reseeds from `NANOBPMN_SLA_MODE`), which is safe for an operational
    /// knob.
    #[serde(rename_all = "camelCase")]
    SetSlaMode {
        mode: String,
    },
    /// Create-placement load gossip (ADR 0014 `balanced`): the sending node's
    /// current composite create-load index, broadcast periodically to every peer
    /// so their weighted placement can steer creates toward nodes with headroom.
    /// `node` is the sender's node id; `load` is its
    /// `create_load_index` (a shedding
    /// node reports `SHED_LOAD`). Fire-and-forget
    /// (no `corr`), not re-broadcast: a stale/absent report is treated as full
    /// headroom, and the reactive shed/reroute layer is the correctness backstop.
    #[serde(rename_all = "camelCase")]
    PressureReport {
        node: u32,
        load: i64,
    },
    /// The sending node is shutting down: answer every `ForwardCreate` with
    /// `await_completion` received on this connection now, as on a timeout, so
    /// that its client still gets the instance key (#5138). Sent only to a peer
    /// that advertises [`cluster_join::FEATURE_END_COMPLETION_WAITS`].
    /// Fire-and-forget (no `corr`).
    EndCompletionWaits,
    /// Leader-durable reclaim solicitation (ADR 0003): a node that just (re)joined
    /// asks its peers to re-announce the promotion epochs they currently lead, so
    /// the rejoining owner can reclaim its statically-owned partitions at
    /// `incumbent_epoch + 1` and fence the failover leader in a SINGLE round. The
    /// promotion epoch is in-memory and resets on restart, so without this the
    /// rejoined owner starts at epoch 1, loses the fence to the higher-epoch
    /// failover leader, and must climb one epoch per recovery tick — each climb a
    /// fresh election that, under sustained writes, produces the `leader_reject`
    /// storm. `from_node` is the soliciting node's id. Fire-and-forget (no `corr`):
    /// the recipient replies with its standing [`Promote`](ClientFrame::Promote)
    /// frames for the partitions it leads; a dropped solicit is retried on the next
    /// recovery tick within the grace window.
    #[serde(rename_all = "camelCase")]
    SolicitPromotions {
        from_node: u64,
    },
    /// **Leadership hand-off — request (owner → incumbent).** A rejoining static
    /// owner asks the current failover leader of `partition` to hand leadership
    /// back via a real openraft membership change (add the owner as a learner,
    /// catch it up, then `change_membership` to it) rather than the owner forming
    /// a competing fresh single-voter group. This avoids the two-lineage election
    /// war (competing groups driving each other's raft term up under load).
    /// `requester_node`/`requester_addr` identify the returning owner so the
    /// incumbent can add it as a learner. Answered with [`HandoffAck`] then a
    /// terminal [`HandoffComplete`]/[`HandoffFailed`].
    #[serde(rename_all = "camelCase")]
    RequestHandoff {
        partition: u64,
        requester_node: u64,
        requester_addr: String,
    },
    /// **Leadership hand-off — acknowledgement (incumbent → owner).** The incumbent
    /// leader reserved its per-partition handoff lease and is starting the
    /// hand-off (`accepted = true`), or declined because it does not raft-lead
    /// `partition` or a hand-off/promotion is already in flight (`accepted =
    /// false`). `incumbent_epoch` is the app-promotion epoch the incumbent holds,
    /// so the owner can fence strictly above it if the hand-off later fails and it
    /// must fall back to a self-promote.
    #[serde(rename_all = "camelCase")]
    HandoffAck {
        partition: u64,
        incumbent_epoch: u64,
        accepted: bool,
        /// The incumbent's node id (#3479 review), so the owner knows where to
        /// send its [`HandoffReserved`] confirmation. Absent from an older
        /// incumbent, which never waits for one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incumbent_node: Option<u64>,
    },
    /// **Leadership hand-off — reservation confirmed (owner → incumbent).**
    /// The owner durably recorded the hand-off promotion epoch `epoch`
    /// (`incumbent_epoch + 1`) in its formed-epoch watermark (#3479 review).
    /// The incumbent transfers the vote only after this arrives, so no
    /// restart of the owner can let a fresh self-promotion reuse the epoch
    /// the inherited lineage carries. Sent only to an incumbent advertising
    /// [`cluster_join::FEATURE_HANDOFF_RESERVATION`].
    #[serde(rename_all = "camelCase")]
    HandoffReserved {
        partition: u64,
        epoch: u64,
        requester_node: u64,
    },
    /// **Leadership hand-off — success (incumbent → owner).** The incumbent's
    /// `change_membership` committed the uniform config with the owner as the sole
    /// voter; the incumbent has stepped down to a learner. `epoch` is the new
    /// app-promotion epoch (`incumbent_epoch + 1`, naming the owner) the owner
    /// must adopt so a later stale [`Promote`]/[`SolicitPromotions`] can't undo
    /// the hand-off. After this the owner genuinely raft-leads `partition`.
    #[serde(rename_all = "camelCase")]
    HandoffComplete {
        partition: u64,
        epoch: u64,
        new_leader: u64,
    },
    /// **Leadership hand-off — failure (incumbent → owner).** The incumbent
    /// aborted the hand-off (learner catch-up timed out, it lost leadership, or a
    /// membership step errored). `joint_suspected = true` means a
    /// `change_membership` may have committed the JOINT config but not the final
    /// uniform one, so the group could require a quorum of BOTH voter sets — the
    /// owner MUST NOT fall back to forming a fresh competing group (that would
    /// diverge), and should instead retry the hand-off / wait. `reason` is a short
    /// human-readable diagnostic.
    #[serde(rename_all = "camelCase")]
    HandoffFailed {
        partition: u64,
        joint_suspected: bool,
        reason: String,
    },
    /// **Intra-cluster only.** Applies a replicated configuration command —
    /// a cluster-variable command (#1657 —
    /// `Create`/`Update`/`DeleteClusterVariable`) or a global-listener command
    /// (#3277 — `Create`/`Update`/`DeleteGlobalTaskListener`, sent only once
    /// every peer advertises [`cluster_join::FEATURE_GLOBAL_LISTENERS`]) — on global partition
    /// `partition`, which the receiving node leads, through its replicated
    /// funnel. Sent only once every peer advertises
    /// [`cluster_join::FEATURE_CLUSTER_VARIABLES`] (ADR 0066 rolling-upgrade gate). Answered
    /// by a `CommandResult`: 200 carrying the post-apply variable record (JSON,
    /// or `null` once deleted), or the engine rejection's status (409 / 404).
    #[serde(rename_all = "camelCase")]
    ApplyClusterVariable {
        corr: u64,
        partition: u64,
        #[schemars(with = "serde_json::Value")]
        command: nanobpmn_engine_core::Command,
    },
    /// **Intra-cluster only.** Sets (`phase: Some`) and/or reads the
    /// replicated exporting phase (#3276) of global partition `partition`,
    /// which the receiving node leads, through its replicated funnel. Sent
    /// only once every peer advertises
    /// [`cluster_join::FEATURE_EXPORTING_CONTROL`]. Answered by a
    /// `CommandResult`: 200 carrying the partition's phase after the change
    /// (JSON), or an error status with its detail.
    #[serde(rename_all = "camelCase")]
    ExportingPhase {
        corr: u64,
        partition: u64,
        #[schemars(with = "Option<String>")]
        phase: Option<nanobpmn_engine_core::ExportingPhase>,
        /// The request revision (#3427) carried into
        /// `Command::SetExportingPhase`; ignored for a read. `serde(default)`:
        /// absent means 0.
        #[serde(default)]
        revision: u64,
    },
    /// **Intra-cluster only.** Reads this replica's own APPLIED exporting
    /// phase (#3740) of global partition `partition`, which the receiving
    /// node hosts as a leader or a follower. No leader read barrier: the
    /// gateway aggregates every replica's answer, so a follower still behind
    /// a committed pause shows up as `MIXED`. Sent only once every peer
    /// advertises [`cluster_join::FEATURE_EXPORTING_REPLICA_STATUS`].
    /// Answered by a `CommandResult`: 200 carrying the phase (JSON), or an
    /// error status with its detail.
    #[serde(rename_all = "camelCase")]
    ExportingReplicaPhase {
        corr: u64,
        partition: u64,
    },
    /// **Intra-cluster only.** What partition `from` tells partition
    /// `partition` about history they share (ADR 0075, H7): the definitions of
    /// remote correlations, and deleted instances. `update` is the read
    /// model's `PeerUpdate`. Repeating it is harmless. Sent only to a peer
    /// that advertises [`cluster_join::FEATURE_HISTORY_EXCHANGE`]. Answered by
    /// a `CommandResult`: 204 once the update is durable, else an error, and
    /// the sender tries again.
    #[serde(rename_all = "camelCase")]
    HistoryExchange {
        corr: u64,
        partition: u64,
        from: u64,
        update: Value,
    },
    /// **Intra-cluster only.** An observer about to be promoted manually
    /// (#3782) asks another configured observer which nodes lead or vote in
    /// the partitions' CURRENT lineages, as that observer knows them, so a
    /// lineage only the peer has adopted (an earlier promoted observer) still
    /// gates the promotion. Answered by a `CommandResult`: 200 with
    /// `{"incumbents": [node, ...], "reservationAware": true, "raftLogOnDisk": bool}`.
    /// A promoted observer's hand-back (#4104) asks each returning voter for
    /// `raftLogOnDisk` and refuses unless it is `false`. Any other answer, or none from a peer
    /// that answers the handshake, leaves the discovery inconclusive and the
    /// promotion refuses (fail closed).
    #[serde(rename_all = "camelCase")]
    PromotionLineages {
        corr: u64,
    },
    /// **Intra-cluster only.** A gateway that does not lead the deploy
    /// partition (partition 0) forwards an identity command (#2702) to its
    /// leader, which applies it as the single identity write path and fans the
    /// `IdentityChanged` records out. `caller` is the REST request's caller,
    /// journaled with the command on the owner. Answered by a `CommandResult`:
    /// 200 with the committed events (JSON array), or the rejection's status
    /// with `{"detail", "title"}` (`title` the engine rejection class, when
    /// there is one). Only sent while every peer advertises
    /// `FEATURE_IDENTITY` (ADR 0071).
    #[serde(rename_all = "camelCase")]
    ApplyIdentityCommand {
        corr: u64,
        #[schemars(with = "serde_json::Value")]
        command: nanobpmn_engine_core::identity::IdentityCommand,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(with = "Option<serde_json::Value>")]
        caller: Option<nanobpmn_engine_core::CallerClaims>,
    },
    /// **Intra-cluster only.** Applies the per-partition copy of a committed
    /// resource deletion (#1954, `Command::DeleteResource` with
    /// `distributed: Some(kind)`) on global partition `partition`, which the
    /// receiving node leads, through that partition's own Raft log, so every
    /// replica removes the resource at the same log position. Idempotent: a
    /// partition already holding the tombstone commits nothing. Sent only
    /// while every peer advertises [`cluster_join::FEATURE_RESOURCE_DELETION`].
    /// Answered by a `CommandResult`: 200 (no body) or 503/5xx with the
    /// detail string.
    #[serde(rename_all = "camelCase")]
    ApplyResourceDeletion {
        corr: u64,
        partition: u64,
        resource_key: u64,
        #[schemars(with = "serde_json::Value")]
        kind: nanobpmn_engine_core::DeletedResourceKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
        /// #3209: the copy's drain stamp (`Command::DeleteResource::drain`):
        /// a partition with live instances drains instead of deleting. Set
        /// only while every peer advertises
        /// [`cluster_join::FEATURE_RESOURCE_DELETION_DRAIN`]; absent (`false`)
        /// is the legacy copy.
        #[serde(default, skip_serializing_if = "is_false")]
        drain: bool,
    },
    /// **Intra-cluster only.** Installs (`release: false`) or lifts
    /// (`release: true`) the cross-partition start fence of a resource
    /// deletion (#2279, `Command::FenceResourceDeletion`) on global partition
    /// `partition`, which the receiving node leads, through that partition's
    /// own Raft log. Idempotent. Sent only while every peer advertises
    /// [`cluster_join::FEATURE_RESOURCE_DELETION_FENCE`]. Answered by a
    /// `CommandResult`: 200 (no body), 409 when instances of the definition
    /// are still live on the partition, or 503/5xx with the detail string.
    /// `attempt` (#2447) is the deletion attempt minted on the deployment
    /// partition; `0` (absent) is the legacy, attempt-less fence.
    #[serde(rename_all = "camelCase")]
    ApplyResourceDeletionFence {
        corr: u64,
        partition: u64,
        resource_key: u64,
        release: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation_reference: Option<i64>,
        #[serde(default, skip_serializing_if = "is_zero_attempt")]
        attempt: u64,
        /// #3209: the fence's drain stamp
        /// (`Command::FenceResourceDeletion::drain`): it ignores live
        /// instances (the deletion drains them). Absent (`false`) is the
        /// legacy fence, answered 409 while instances are live.
        #[serde(default, skip_serializing_if = "is_false")]
        drain: bool,
    },
}

/// `skip_serializing_if` for an additive attempt number whose zero is the
/// legacy/absent sentinel (#2447).
fn is_zero_attempt(v: &u64) -> bool {
    *v == 0
}

impl ClientFrame {
    /// The frame's correlation id, echoed on its `CommandResult`; `0` for an
    /// uncorrelated frame. Exhaustive, so a new frame must declare whether it
    /// is correlated (a rejection must keep the id or the caller times out).
    pub fn corr(&self) -> u64 {
        match self {
            Self::CreateInstance { corr, .. } => *corr,
            Self::CompleteJob { corr, .. } => *corr,
            Self::FailJob { corr, .. } => *corr,
            Self::ThrowError { corr, .. } => *corr,
            Self::AwaitInstance { corr, .. } => *corr,
            Self::Deploy { corr, .. } => *corr,
            Self::InstallDeployment { corr, .. } => *corr,
            Self::InstallDeploymentIntoPartition { corr, .. } => *corr,
            Self::InstallDeploymentSlice { corr, .. } => *corr,
            Self::PublishMessage { corr, .. } => *corr,
            Self::BroadcastSignal { corr, .. } => *corr,
            Self::CancelInstance { corr, .. } => *corr,
            Self::SuspendInstance { corr, .. } => *corr,
            Self::DeleteInstanceHistory { corr, .. } => *corr,
            Self::DeleteDecisionInstance { corr, .. } => *corr,
            Self::ForwardInstanceLessCreate { corr, .. } => *corr,
            Self::SetProcessDefinitionSuspension { corr, .. } => *corr,
            Self::ListDefinitionInstances { corr, .. } => *corr,
            Self::ListDecisionRequirementsEvaluations { corr, .. } => *corr,
            Self::ListDecisionEvaluations { corr, .. } => *corr,
            Self::CollectInstanceFacts { corr, .. } => *corr,
            Self::QueryUsageMetrics { corr, .. } => *corr,
            Self::DeleteResource { corr, .. } => *corr,
            Self::ResumeInstance { corr, .. } => *corr,
            Self::MigrateInstance { corr, .. } => *corr,
            Self::ModifyInstance { corr, .. } => *corr,
            Self::RouteSubscription { corr, .. } => *corr,
            Self::AwaitPendingOpens { corr, .. } => *corr,
            Self::ConfirmLeaderQuorum { corr, .. } => *corr,
            Self::RaftReadIndex { corr, .. } => *corr,
            Self::ReadModelPeer { corr, .. } => *corr,
            Self::ReplicaLineage { corr, .. } => *corr,
            Self::ReplicaStatus { corr } => *corr,
            Self::LayoutGroup { corr, .. } => *corr,
            Self::UpdateJobRetries { corr, .. } => *corr,
            Self::UpdateJobTimeout { corr, .. } => *corr,
            Self::UpdateJob { corr, .. } => *corr,
            Self::ReleaseJobActivation { corr, .. } => *corr,
            Self::ForwardAgentInstance { corr, .. } => *corr,
            Self::ResolveIncident { corr, .. } => *corr,
            Self::SetVariables { corr, .. } => *corr,
            Self::ActivateJobs { corr, .. } => *corr,
            Self::ForwardCreate { corr, .. } => *corr,
            Self::GetByKey { corr, .. } => *corr,
            Self::ForwardUserTask { corr, .. } => *corr,
            Self::ForwardAdHocActivation { corr, .. } => *corr,
            Self::Raft { corr, .. } => *corr,
            Self::PromoteSync { corr, .. } => *corr,
            Self::ApplyClusterVariable { corr, .. } => *corr,
            Self::ExportingPhase { corr, .. } => *corr,
            Self::ExportingReplicaPhase { corr, .. } => *corr,
            Self::PromotionLineages { corr } => *corr,
            Self::ApplyIdentityCommand { corr, .. } => *corr,
            Self::ApplyResourceDeletion { corr, .. } => *corr,
            Self::ApplyResourceDeletionFence { corr, .. } => *corr,
            Self::HistoryExchange { corr, .. } => *corr,
            Self::Subscribe { .. }
            | Self::JobCredits { .. }
            | Self::Heartbeat
            | Self::LeaseDigest { .. }
            | Self::RetirementDigest { .. }
            | Self::RetirementWatermark { .. }
            | Self::Promote { .. }
            | Self::SetSlaMode { .. }
            | Self::PressureReport { .. }
            | Self::EndCompletionWaits
            | Self::SolicitPromotions { .. }
            | Self::RequestHandoff { .. }
            | Self::HandoffAck { .. }
            | Self::HandoffReserved { .. }
            | Self::HandoffComplete { .. }
            | Self::HandoffFailed { .. } => 0,
        }
    }

    /// Whether this frame belongs to the **public client protocol** (the surface
    /// documented in `docs/falcon.asyncapi.yaml`) and is therefore permitted on
    /// the client-facing `/falcon` channel.
    ///
    /// Every other variant is an **intra-cluster** frame — the peer-to-peer
    /// control/data plane a forwarding gateway uses to drive the owning node
    /// (deploy install, raft RPCs, promotion/handoff, direct variable/incident
    /// mutation, …). Those must only ever arrive on the authenticated cluster
    /// channel (`/cluster`); accepting them from an unauthenticated public
    /// client socket would expose the entire cluster control plane. See
    /// ADR 0039.
    ///
    /// Note the cluster channel is a **superset**: a forwarding gateway also
    /// sends genuine client frames (`CreateInstance`, `CompleteJob`, `FailJob`,
    /// `ThrowError`) to the owning peer, so `/cluster` accepts everything while
    /// `/falcon` is gated to exactly this public subset.
    pub fn is_public(&self) -> bool {
        matches!(
            self,
            ClientFrame::Subscribe { .. }
                | ClientFrame::JobCredits { .. }
                | ClientFrame::CreateInstance { .. }
                | ClientFrame::CompleteJob { .. }
                | ClientFrame::FailJob { .. }
                | ClientFrame::ThrowError { .. }
                | ClientFrame::AwaitInstance { .. }
                | ClientFrame::Heartbeat
        )
    }

    /// Whether this frame carries a client's command (its own, or one a
    /// gateway forwards for it), as opposed to work the cluster generates
    /// itself (#4043). Only a client's command is subject to the bounded
    /// command admission on the receiving node: shedding internal work would
    /// drop a follow-up of a command that already committed. A forwarding node
    /// can still mark one of these as internal ([`INTERNAL_MEMBER`]).
    /// Exhaustive: a new frame must be classified.
    pub fn is_client_command(&self) -> bool {
        use ClientFrame as F;
        match self {
            F::Subscribe { .. }
            | F::JobCredits { .. }
            | F::CreateInstance { .. }
            | F::CompleteJob { .. }
            | F::FailJob { .. }
            | F::ThrowError { .. }
            | F::AwaitInstance { .. }
            | F::Heartbeat
            | F::Deploy { .. }
            | F::PublishMessage { .. }
            | F::BroadcastSignal { .. }
            | F::CancelInstance { .. }
            | F::SuspendInstance { .. }
            | F::ResumeInstance { .. }
            | F::MigrateInstance { .. }
            | F::ModifyInstance { .. }
            | F::DeleteInstanceHistory { .. }
            | F::DeleteDecisionInstance { .. }
            | F::ForwardInstanceLessCreate { .. }
            | F::SetProcessDefinitionSuspension { .. }
            | F::DeleteResource { .. }
            | F::UpdateJobRetries { .. }
            | F::UpdateJobTimeout { .. }
            | F::UpdateJob { .. }
            | F::ForwardAgentInstance { .. }
            | F::ResolveIncident { .. }
            | F::SetVariables { .. }
            | F::ActivateJobs { .. }
            | F::ForwardCreate { .. }
            | F::ForwardUserTask { .. }
            | F::ForwardAdHocActivation { .. }
            | F::ApplyClusterVariable { .. }
            | F::ApplyIdentityCommand { .. }
            // A pause or resume.
            | F::ExportingPhase { phase: Some(_), .. } => true,
            // The gateway's own cleanup.
            F::ReleaseJobActivation { .. }
            // Copies and follow-ups of committed commands.
            | F::InstallDeployment { .. }
            | F::InstallDeploymentIntoPartition { .. }
            | F::InstallDeploymentSlice { .. }
            | F::RouteSubscription { .. }
            | F::ApplyResourceDeletion { .. }
            | F::ApplyResourceDeletionFence { .. }
            // Reads and barriers between nodes.
            | F::ListDefinitionInstances { .. }
            | F::ListDecisionRequirementsEvaluations { .. }
            | F::ListDecisionEvaluations { .. }
            | F::CollectInstanceFacts { .. }
            | F::QueryUsageMetrics { .. }
            | F::GetByKey { .. }
            | F::AwaitPendingOpens { .. }
            | F::RaftReadIndex { .. }
            | F::ReadModelPeer { .. }
            | F::ReplicaLineage { .. }
            | F::ReplicaStatus { .. }
            | F::LayoutGroup { .. }
            | F::ConfirmLeaderQuorum { .. }
            // The cluster control plane.
            | F::Raft { .. }
            | F::LeaseDigest { .. }
            | F::RetirementDigest { .. }
            | F::RetirementWatermark { .. }
            | F::Promote { .. }
            | F::PromoteSync { .. }
            | F::SetSlaMode { .. }
            | F::PressureReport { .. }
            | F::EndCompletionWaits
            | F::SolicitPromotions { .. }
            | F::RequestHandoff { .. }
            | F::HandoffAck { .. }
            | F::HandoffReserved { .. }
            | F::HandoffComplete { .. }
            | F::HandoffFailed { .. }
            // Without a phase it only reads the current one.
            | F::ExportingPhase { phase: None, .. }
            | F::ExportingReplicaPhase { .. }
            | F::HistoryExchange { .. }
            | F::PromotionLineages { .. } => false,
        }
    }
}

/// The instruction set of a process-instance modification (`POST
/// /v2/process-instances/{key}/modification`), already mapped from the REST
/// request onto the engine's `Command::ModifyInstance` fields. It is the single
/// payload shared by the REST handler, the intra-cluster
/// [`ClientFrame::ModifyInstance`] forward and the owning node's local apply, so
/// the three cannot drift.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModifyInstanceInstructions {
    /// Elements to activate (with root variables, scoped variable instructions
    /// and an optional ancestor element instance).
    #[serde(default)]
    #[schemars(with = "serde_json::Value")]
    pub activate_instructions: Vec<nanobpmn_engine_core::ActivateElementInstruction>,
    /// Element instance keys to terminate (terminate-by-key).
    #[serde(default)]
    pub terminate_instructions: Vec<u64>,
    /// Element ids whose active instances to terminate (terminate-by-id).
    #[serde(default)]
    pub terminate_element_ids: Vec<String>,
    /// Move instructions (Camunda 8.9 `moveInstructions`).
    #[serde(default)]
    #[schemars(with = "serde_json::Value")]
    pub move_instructions: Vec<nanobpmn_engine_core::MoveInstruction>,
}

/// Which process-definition versions a suspend/resume request (#2177)
/// selects: one version by key, or by BPMN id (every version, or one). The
/// single type shared by the REST handlers, the intra-cluster
/// [`ClientFrame::SetProcessDefinitionSuspension`] forward and the owner's
/// apply, so the three cannot drift.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "by", rename_all = "camelCase")]
pub enum DefinitionSelection {
    #[serde(rename_all = "camelCase")]
    Key { process_definition_key: u64 },
    #[serde(rename_all = "camelCase")]
    Id {
        process_definition_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
    },
}

/// One selected version and whether a suspend/resume request changed its
/// suspension state (`false` = it was already in the requested state). The
/// body of a successful [`ClientFrame::SetProcessDefinitionSuspension`] reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DefinitionSuspensionOutcome {
    pub process_definition_key: u64,
    pub version: i32,
    pub changed: bool,
}

/// Which Falcon channel a connection arrived on. The public `/falcon` channel is
/// restricted to the client protocol ([`ClientFrame::is_public`]); the
/// authenticated `/cluster` channel carries the full intra-cluster protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    /// Public, client-facing endpoint (`/falcon`). Peer/control frames rejected.
    Client,
    /// Authenticated intra-cluster endpoint (`/cluster`). Accepts every frame.
    Cluster,
}

/// The kind of entity a [`ClientFrame::GetByKey`] read targets, selecting which
/// read-model lookup the owning peer runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum ReadKind {
    ProcessInstance,
    Incident,
    UserTask,
    Variable,
    ElementInstance,
    /// Existence + state of a process instance's history across the owning
    /// shard's live store AND terminal archive (#1948), answered as
    /// `{"state": "<STATE>"}`. Only sent by history deletion, which first
    /// requires every peer to advertise
    /// `FEATURE_PROCESS_INSTANCE_HISTORY_DELETION`, so an older peer never
    /// receives a variant it cannot decode.
    ProcessInstanceHistory,
    /// Per-element statistics over one owned process instance's element
    /// instances (#3206 review), answered as a
    /// `ProcessInstanceElementStatisticsQueryResult`; 404 when the owner holds
    /// no such instance. Only sent to a peer advertising
    /// `FEATURE_REST_PARITY_READS`, so an older peer never receives a variant
    /// it cannot decode.
    ProcessInstanceElementStatistics,
}

/// The user-task mutation a [`ClientFrame::ForwardUserTask`] carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum UserTaskOp {
    Assign,
    Complete,
    Unassign,
    Update,
}
///
/// `Deserialize` is derived so the peer uplink (a node acting as a falcon
/// client to its cluster peers) can decode a peer's responses.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ServerFrame {
    /// Sent once on connect: the initial submission window and heartbeat cadence.
    #[serde(rename_all = "camelCase")]
    Welcome {
        submission_credits: i64,
        heartbeat_ms: u64,
    },
    /// A pushed activated job (consumes one job-delivery credit). `job` is the
    /// same shape as a REST `ActivatedJobResult`, carried as a pre-serialized raw
    /// JSON value so the hot dispatch path serializes each job exactly once (no
    /// intermediate `serde_json::Value` tree) and the writer emits it verbatim.
    Job {
        #[schemars(with = "serde_json::Map<String, Value>")]
        job: Box<serde_json::value::RawValue>,
        /// When the job was activated (epoch ms, its leader's clock), for the
        /// gateway to give it up if it is never written (#4902). Never sent.
        #[serde(skip)]
        activated_at: Option<u64>,
    },
    /// Ack/result for a create/complete/fail/throwError, correlated by `corr`.
    #[serde(rename_all = "camelCase")]
    CommandResult {
        corr: u64,
        status: u16,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        body: Option<Value>,
    },
    /// Async await-completion: emitted when an awaited instance reaches a terminal
    /// state, routed back by the create's `corr`.
    #[serde(rename_all = "camelCase")]
    InstanceCompleted {
        corr: u64,
        process_instance_key: String,
        process_completed: bool,
        variables: Value,
    },
    /// **Intra-cluster only.** One slice of a [`ServerFrame::CommandResult`]
    /// too large for one cluster WebSocket message (#3690): a committed
    /// forwarded write (a decision evaluation's output and audit, a created
    /// instance's variables) can exceed the peer message limit, and the
    /// writer already committed it, so it is never re-evaluated. The replying
    /// node serializes the result's `{status, body}` to JSON once and cuts it
    /// ([`reply_transfer`]); the requesting node appends slice `seq` for
    /// `corr` (strictly in order, from `seq` 0) and resolves the request on
    /// the `last` one exactly as if one `CommandResult` had arrived. Only a
    /// reply that would not fit one message is sliced, so a peer predating
    /// #3690 (which ignores the unknown tag) sees no change for any reply it
    /// could have received before.
    #[serde(rename_all = "camelCase")]
    CommandResultSlice {
        corr: u64,
        /// The slice's position in its reply, from 0.
        seq: u64,
        /// A slice of the reply's serialized `{status, body}` JSON, cut on a
        /// char boundary.
        bytes: String,
        /// Whether this slice completes the reply.
        #[serde(default)]
        last: bool,
    },
    /// Grants the client additional submission (create-side) capacity.
    SubmissionCredits {
        n: i64,
    },
    /// Coarse fleet pressure signal.
    #[serde(rename_all = "camelCase")]
    Pressure {
        level: PressureLevel,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after_ms: Option<u64>,
    },
    /// Server-advised worker concurrency: the active dispatch width the
    /// worker-concurrency governor has converged on. A cooperating SDK can park
    /// (idle) its subscribers down toward this target so an over-provisioned fleet
    /// stops swamping the single push dispatcher (which halves throughput past the
    /// ~50-worker/node knee). `0` = no advice (governor disabled). Edge-triggered:
    /// broadcast once each time the target changes, so clients self-size without
    /// polling. Purely advisory — the server also enforces the cap by truncating
    /// each job type's per-pass fan-out, so uncooperative clients are still bounded.
    #[serde(rename_all = "camelCase")]
    WorkerAdvice {
        recommended_concurrency: i64,
    },
    Heartbeat,
}

/// The coarse fleet pressure level a [`ServerFrame::Pressure`] carries
/// (#2536: a Rust enum, not a free string, so the derived wire schema — and the
/// AsyncAPI spec guarded against it — lists exactly the values the server sends).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum PressureLevel {
    /// Create admission is blocked: back off new creates for `retryAfterMs`.
    Red,
    /// Pressure cleared: creates may resume.
    Green,
}

/// The top-level member a forwarding node adds to a [`ClientFrame`] it sends
/// to a peer, carrying the original command's authenticated caller (#2700,
/// ADR 0071): the peer records that caller, never the forwarding node.
/// Additive: a peer predating #2700 ignores the unknown member, and a frame
/// without it decodes with no caller. It is honoured ONLY on the
/// authenticated cluster channel; a client-supplied `caller` is ignored.
pub const CALLER_MEMBER: &str = "caller";

/// Encodes `frame` for a peer, with `caller` as the [`CALLER_MEMBER`] when
/// present. Without a caller this is exactly the frame's own wire form.
pub fn encode_attributed_frame(
    frame: &ClientFrame,
    caller: Option<&nanobpmn_engine_core::CallerClaims>,
) -> serde_json::Result<String> {
    encode_forwarded_frame(frame, caller, false, false)
}

/// Marks a forwarded frame as a trusted operator action of the forwarding
/// node (#4092: a console or debug-endpoint cancellation), never a client's
/// write. Additive like [`CALLER_MEMBER`]: an older peer ignores it, and it is
/// honoured ONLY on the authenticated cluster channel; a client-supplied
/// member is ignored.
pub const OPERATOR_MEMBER: &str = "operatorOrigin";

/// Marks a forwarded client-command frame
/// ([`ClientFrame::is_client_command`]) as the forwarding node's own internal
/// work (#4043), e.g. the rest of a fan-out that already committed somewhere:
/// the receiver never sheds it. Additive like [`CALLER_MEMBER`]: an older peer
/// ignores it, and it is honoured ONLY on the authenticated cluster channel.
pub const INTERNAL_MEMBER: &str = "internalOrigin";

/// [`encode_attributed_frame`], plus `"operatorOrigin": true` when `operator`
/// and `"internalOrigin": true` when `internal` and the frame type does not
/// already say so. Without any of them this is exactly the frame's own wire
/// form.
pub fn encode_forwarded_frame(
    frame: &ClientFrame,
    caller: Option<&nanobpmn_engine_core::CallerClaims>,
    operator: bool,
    internal: bool,
) -> serde_json::Result<String> {
    encode_forwarded_work(frame, caller, operator, internal, false)
}

/// Marks a forwarded frame as the continuation of a request some partition
/// already accepted (#4575), so the receiving owner does not hold it while
/// strict engine enforcement waits. That is its ONLY job: whether the receiver
/// may shed the frame is [`INTERNAL_MEMBER`]'s, and neither mark implies the
/// other. Opt-in: set only inside an explicit continuation scope, never for
/// unscoped work. Additive like [`OPERATOR_MEMBER`]: an older peer ignores it,
/// and it is honoured ONLY on the authenticated cluster channel; a
/// client-supplied member is ignored.
pub const INTERNAL_WORK_MEMBER: &str = "internalWork";

/// [`encode_forwarded_frame`], plus `"internalWork": true` when
/// `continuation`.
pub fn encode_forwarded_work(
    frame: &ClientFrame,
    caller: Option<&nanobpmn_engine_core::CallerClaims>,
    operator: bool,
    internal: bool,
    continuation: bool,
) -> serde_json::Result<String> {
    let internal = internal && frame.is_client_command();
    // A Raft RPC is replication traffic, never forwarded client work: it
    // carries no markers, so it keeps the direct serializer (no payload-sized
    // `Value` copy per AppendEntries).
    if matches!(frame, ClientFrame::Raft { .. })
        || (caller.is_none() && !operator && !internal && !continuation)
    {
        return serde_json::to_string(frame);
    }
    let mut value = serde_json::to_value(frame)?;
    if let Value::Object(members) = &mut value {
        if let Some(caller) = caller {
            members.insert(CALLER_MEMBER.to_string(), serde_json::to_value(caller)?);
        }
        if operator {
            members.insert(OPERATOR_MEMBER.to_string(), Value::Bool(true));
        }
        if internal {
            members.insert(INTERNAL_MEMBER.to_string(), Value::Bool(true));
        }
        if continuation {
            members.insert(INTERNAL_WORK_MEMBER.to_string(), Value::Bool(true));
        }
    }
    serde_json::to_string(&value)
}

/// Whether a received frame's text carries `"operatorOrigin": true`. Fails
/// closed: an absent, non-boolean or unparsable member is `false`, so the
/// frame is treated as an ordinary client write.
pub fn decode_frame_operator(text: &str) -> bool {
    #[derive(Deserialize)]
    struct Probe {
        #[serde(default, rename = "operatorOrigin")]
        operator: Option<Value>,
    }
    serde_json::from_str::<Probe>(text)
        .ok()
        .and_then(|p| p.operator)
        .is_some_and(|v| v == Value::Bool(true))
}

/// Whether a received frame's text carries `"internalWork": true`. Fails
/// closed: an absent, non-boolean or unparsable member is `false`, so the
/// frame is held like any client write while strict enforcement waits.
pub fn decode_frame_internal_work(text: &str) -> bool {
    #[derive(Deserialize)]
    struct Probe {
        #[serde(default, rename = "internalWork")]
        continuation: Option<Value>,
    }
    serde_json::from_str::<Probe>(text)
        .ok()
        .and_then(|p| p.continuation)
        .is_some_and(|v| v == Value::Bool(true))
}

/// On whose behalf a peer forwarded a frame, read from its members.
#[derive(Debug, Default, PartialEq)]
pub struct FrameOrigin {
    /// The original caller ([`CALLER_MEMBER`]).
    pub caller: Option<nanobpmn_engine_core::CallerClaims>,
    /// Whether the forwarding node marked it internal ([`INTERNAL_MEMBER`]).
    /// Absent (every older peer) or anything but `true` is `false`.
    pub internal: bool,
}

impl FrameOrigin {
    /// Whether `frame`, received from a peer, is a client's command the
    /// receiver may shed: by its type, unless the peer marked it internal.
    pub fn is_client_command(&self, frame: &ClientFrame) -> bool {
        frame.is_client_command() && !self.internal
    }
}

/// The [`FrameOrigin`] of a received frame's text. Only its members are read;
/// the frame itself is decoded separately, so a frame without them (every
/// client frame, every pre-#2700 peer) decodes exactly as before. A malformed
/// `caller` is an error, never a silently unattributed command.
pub fn decode_frame_origin(text: &str) -> Result<FrameOrigin, String> {
    #[derive(Deserialize)]
    struct Probe {
        #[serde(default)]
        caller: Option<nanobpmn_engine_core::CallerClaims>,
        #[serde(default, rename = "internalOrigin")]
        internal: Option<Value>,
    }
    serde_json::from_str::<Probe>(text)
        .map(|p| FrameOrigin {
            caller: p.caller,
            internal: p.internal == Some(Value::Bool(true)),
        })
        .map_err(|e| format!("malformed `{CALLER_MEMBER}`: {e}"))
}

/// The caller of a received frame's text (see [`decode_frame_origin`]).
pub fn decode_frame_caller(
    text: &str,
) -> Result<Option<nanobpmn_engine_core::CallerClaims>, String> {
    decode_frame_origin(text).map(|origin| origin.caller)
}

#[cfg(test)]
mod caller_member_tests {
    use super::*;

    #[test]
    fn caller_member_round_trips_and_is_additive() {
        let frame = ClientFrame::Heartbeat;
        let plain = encode_attributed_frame(&frame, None).unwrap();
        assert_eq!(plain, serde_json::to_string(&frame).unwrap());
        assert_eq!(decode_frame_caller(&plain).unwrap(), None);
        let alice = nanobpmn_engine_core::CallerClaims::user("basic:alice");
        let text = encode_attributed_frame(&frame, Some(&alice)).unwrap();
        // The frame still decodes as itself (an old peer ignores `caller`).
        assert!(matches!(
            serde_json::from_str::<ClientFrame>(&text).unwrap(),
            ClientFrame::Heartbeat
        ));
        assert_eq!(decode_frame_caller(&text).unwrap(), Some(alice));
        assert!(decode_frame_caller(r#"{"type":"heartbeat","caller":7}"#).is_err());
    }

    /// #4575: the continuation mark round-trips, is additive, fails closed on
    /// anything but `true`, and is not the internal-origin mark.
    #[test]
    fn internal_work_member_round_trips_and_fails_closed() {
        let frame = ClientFrame::Heartbeat;
        let plain = encode_forwarded_work(&frame, None, false, false, false).unwrap();
        assert!(!decode_frame_internal_work(&plain));
        assert_eq!(plain, serde_json::to_string(&frame).unwrap());
        let marked = encode_forwarded_work(&frame, None, false, false, true).unwrap();
        let raft = ClientFrame::Raft {
            corr: 1,
            partition: 0,
            rpc: "{}".into(),
            zip: false,
        };
        assert_eq!(
            encode_forwarded_work(&raft, None, true, true, true).unwrap(),
            serde_json::to_string(&raft).unwrap(),
            "a Raft RPC never carries forwarded-work markers"
        );
        assert!(decode_frame_internal_work(&marked));
        assert!(!decode_frame_operator(&marked));
        // R9356: the two marks are independent, in both directions.
        assert!(!decode_frame_origin(&marked).unwrap().internal);
        let origin_only = encode_forwarded_frame(&frame, None, false, true).unwrap();
        assert!(decode_frame_origin(&origin_only).unwrap().internal);
        assert!(!decode_frame_internal_work(&origin_only));
        assert!(matches!(
            serde_json::from_str::<ClientFrame>(&marked).unwrap(),
            ClientFrame::Heartbeat
        ));
        assert!(!decode_frame_internal_work(
            r#"{"type":"heartbeat","internalWork":"true"}"#
        ));
        assert!(!decode_frame_internal_work("not json"));
    }

    /// #4092: the operator-origin member round-trips, is additive, and fails
    /// closed on anything but `true`.
    #[test]
    fn operator_member_round_trips_and_fails_closed() {
        let frame = ClientFrame::Heartbeat;
        let plain = encode_forwarded_frame(&frame, None, false, false).unwrap();
        assert_eq!(plain, serde_json::to_string(&frame).unwrap());
        assert!(!decode_frame_operator(&plain));
        let marked = encode_forwarded_frame(&frame, None, true, false).unwrap();
        assert!(decode_frame_operator(&marked));
        assert!(matches!(
            serde_json::from_str::<ClientFrame>(&marked).unwrap(),
            ClientFrame::Heartbeat
        ));
        assert!(!decode_frame_operator(
            r#"{"type":"heartbeat","operatorOrigin":"true"}"#
        ));
        assert!(!decode_frame_operator(
            r#"{"type":"heartbeat","operatorOrigin":1}"#
        ));
        assert!(!decode_frame_operator("not json"));
    }

    /// #4043: the internal mark travels only on client-command frames, is
    /// additive, and defaults to "a client's command" for an older peer.
    #[test]
    fn internal_member_round_trips_on_client_command_frames_only() {
        let cancel: ClientFrame =
            serde_json::from_str(r#"{"type":"cancelInstance","corr":1,"instanceKey":"7"}"#)
                .unwrap();
        assert!(cancel.is_client_command());
        let plain = encode_forwarded_frame(&cancel, None, false, false).unwrap();
        assert!(
            decode_frame_origin(&plain)
                .unwrap()
                .is_client_command(&cancel)
        );
        let marked = encode_forwarded_frame(&cancel, None, false, true).unwrap();
        assert!(
            !decode_frame_origin(&marked)
                .unwrap()
                .is_client_command(&cancel)
        );
        let install: ClientFrame = serde_json::from_str(
            r#"{"type":"installDeploymentIntoPartition","corr":1,"partition":1,"version":1,"events":[]}"#,
        )
        .unwrap();
        assert!(!FrameOrigin::default().is_client_command(&install));
        assert!(serde_json::from_str::<ClientFrame>(&marked).is_ok());
        assert!(
            !decode_frame_origin(r#"{"type":"x","internalOrigin":1}"#)
                .unwrap()
                .internal
        );
        // A pause/resume is a client's command; the same frame as a read is not.
        let exporting = |phase| ClientFrame::ExportingPhase {
            corr: 1,
            partition: 1,
            phase,
            revision: 1,
        };
        let pause = exporting(Some(nanobpmn_engine_core::ExportingPhase::Paused));
        assert!(FrameOrigin::default().is_client_command(&pause));
        let marked = encode_forwarded_frame(&pause, None, false, true).unwrap();
        assert!(
            !decode_frame_origin(&marked)
                .unwrap()
                .is_client_command(&pause)
        );
        assert!(!FrameOrigin::default().is_client_command(&exporting(None)));
        let solicit = ClientFrame::SolicitPromotions { from_node: 1 };
        assert!(!solicit.is_client_command());
        assert_eq!(
            encode_forwarded_frame(&solicit, None, false, true).unwrap(),
            serde_json::to_string(&solicit).unwrap(),
            "a frame internal by type needs no mark"
        );
    }

    #[test]
    fn subscribe_decodes_rest_tenant_scoping() {
        // #2620: the frame carries REST `activateJobs` tenant scoping instead
        // of silently dropping it.
        let f: ClientFrame = serde_json::from_str(
            r#"{"type":"subscribe","jobType":"t","tenantIds":["acme"],"tenantFilter":"ASSIGNED"}"#,
        )
        .unwrap();
        match f {
            ClientFrame::Subscribe {
                tenant_ids,
                tenant_filter,
                ..
            } => {
                assert_eq!(tenant_ids, Some(vec!["acme".to_string()]));
                assert_eq!(tenant_filter, Some(TenantFilter::Assigned));
            }
            other => panic!("expected subscribe, got {other:?}"),
        }
        assert!(
            serde_json::from_str::<ClientFrame>(
                r#"{"type":"subscribe","jobType":"t","tenantFilter":"BOGUS"}"#
            )
            .is_err(),
            "an unknown tenantFilter is rejected, not ignored"
        );
    }

    #[test]
    fn tenant_scope_admits_follows_rest_semantics() {
        let d = "<default>";
        let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // Absent / empty list: the default tenant only.
        assert!(tenant_scope_admits(None, None, None, d, d));
        assert!(!tenant_scope_admits(None, None, None, d, "acme"));
        assert!(tenant_scope_admits(
            Some(&[]),
            Some(TenantFilter::Provided),
            None,
            d,
            d
        ));
        // Provided list: exactly the listed tenants.
        let acme = ids(&["acme"]);
        assert!(tenant_scope_admits(Some(&acme), None, None, d, "acme"));
        assert!(!tenant_scope_admits(Some(&acme), None, None, d, d));
        let both = ids(&["acme", d]);
        assert!(tenant_scope_admits(
            Some(&both),
            Some(TenantFilter::Provided),
            None,
            d,
            d
        ));
        // Assigned: the principal's tenants (the default tenant), ignoring the list.
        assert!(tenant_scope_admits(
            Some(&acme),
            Some(TenantFilter::Assigned),
            None,
            d,
            d
        ));
        assert!(!tenant_scope_admits(
            Some(&acme),
            Some(TenantFilter::Assigned),
            None,
            d,
            "acme"
        ));
        // Assigned with tenant checks enforced: exactly the memberships (#2620).
        assert!(!tenant_scope_admits(
            None,
            Some(TenantFilter::Assigned),
            Some(&acme),
            d,
            d
        ));
        assert!(tenant_scope_admits(
            None,
            Some(TenantFilter::Assigned),
            Some(&acme),
            d,
            "acme"
        ));
        assert!(!tenant_scope_admits(
            None,
            Some(TenantFilter::Assigned),
            Some(&[]),
            d,
            d
        ));
        assert!(tenant_scope_admits(
            None,
            Some(TenantFilter::Assigned),
            Some(&both),
            d,
            d
        ));
        // The membership set never widens a PROVIDED scope.
        assert!(!tenant_scope_admits(Some(&acme), None, Some(&both), d, d));
    }
}

/// The JSON Schema derived from [`ClientFrame`] (#2536): the single source of
/// truth `docs/falcon.asyncapi.yaml` is checked against field by field.
pub fn client_frame_schema() -> Value {
    schemars::schema_for!(ClientFrame).to_value()
}

/// The JSON Schema derived from [`ServerFrame`] (#2536). See
/// [`client_frame_schema`].
pub fn server_frame_schema() -> Value {
    schemars::schema_for!(ServerFrame).to_value()
}

/// HTTP header a peer presents on the `/cluster` handshake to authenticate
/// (defined once in `nano_server_net::secret`).
pub use nano_server_net::secret::CLUSTER_SECRET_HEADER;

/// The intra-cluster shared secrets (epic #2533 seam): the set installed by the
/// gateway's config loader, else one secret from `NANOBPMN_CLUSTER_SECRET`.
/// `None` when unconfigured; a multi-node gateway then refuses to start
/// (#2302), and a single node mounts no `/cluster`.
pub fn cluster_secrets() -> Option<std::sync::Arc<nano_server_net::secret::SharedClusterSecrets>> {
    nano_server_net::secret::cluster_secrets()
}

/// The secret this node presents on the `/cluster` handshake (the current
/// secret of [`cluster_secrets`]). An empty/absent value is `None`.
pub fn cluster_secret_from_env() -> Option<String> {
    cluster_secrets()
        .map(|s| s.current_string())
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod corr_tests {
    use super::*;

    #[test]
    fn corr_reports_the_correlation_id_of_correlated_frames() {
        let f: ClientFrame = serde_json::from_value(serde_json::json!({
            "type": "getByKey", "corr": 42, "kind": "incident", "key": 1
        }))
        .unwrap();
        assert_eq!(f.corr(), 42);
        assert_eq!(ClientFrame::Heartbeat.corr(), 0);
    }
}

/// RUSTSEC-2026-0650 / RUSTSEC-2026-0649 (#2617): nesting a value under the
/// private `$serde_json::private::RawValue` key bypassed the 128-level
/// recursion limit, so an untrusted frame could overflow the stack. Both
/// directions of the Falcon wire (and the `RawValue`-carrying `ServerFrame`)
/// must reject such a frame with an error, on a deliberately small stack.
#[cfg(test)]
mod rawvalue_nesting_advisory_tests {
    use super::*;

    const LAYERS: usize = 8;

    fn nested_raw_value_payload() -> String {
        // Upstream regression shape (serde-rs/json#1383): each layer is the
        // private RawValue key whose *string* holds 120 nested arrays wrapping
        // the previous layer, so every layer restarts the 128-deep budget.
        let mut nested = "1".to_string();
        for _ in 0..LAYERS {
            let text = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120))
                .replace('\\', "\\u005c")
                .replace('"', "\\u0022");
            nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
        }
        nested
    }

    fn on_small_stack(f: impl FnOnce() -> bool + Send + 'static) -> bool {
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(f)
            .expect("spawn")
            .join()
            .expect("decoder must not overflow the stack")
    }

    #[test]
    fn client_frame_rejects_nested_private_raw_value() {
        // The attacker-controlled spot: instance variables on a createInstance.
        let text = format!(
            "{{\"type\":\"createInstance\",\"corr\":1,\"variables\":{{\"v\":{}}}}}",
            nested_raw_value_payload()
        );
        assert!(on_small_stack(move || serde_json::from_str::<ClientFrame>(
            &text
        )
        .is_err()));
    }

    #[test]
    fn server_frame_rejects_nested_private_raw_value() {
        let text = format!(
            "{{\"type\":\"job\",\"job\":{}}}",
            nested_raw_value_payload()
        );
        assert!(on_small_stack(move || serde_json::from_str::<ServerFrame>(
            &text
        )
        .is_err()));
        let text = nested_raw_value_payload();
        assert!(on_small_stack(
            move || serde_json::from_str::<Value>(&text).is_err()
        ));
    }
}
