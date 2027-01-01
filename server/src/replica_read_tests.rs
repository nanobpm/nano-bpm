//! #4502: a restarting owner whose read model is still projecting its
//! backlog must never serve an ACTIVE row for an instance its partition has
//! already completed (a survivor may have served it COMPLETED through the
//! replica fallback, #4165).

use nanobpmn_engine_core::ProcessInstanceState as S;

use super::*;

/// Every state in every situation (#4919): an ended row is always served, any
/// other one only on a caught-up, still installed member whose engine holds
/// the instance in that same state.
#[test]
fn owner_row_servable_is_exhaustively_correct() {
    use EngineInstanceView::{Absent, Held, Unknown};
    let states = [
        S::Active,
        S::Suspended,
        S::Terminating,
        S::Completed,
        S::Terminated,
    ];
    let engines = states.map(Held).into_iter().chain([Absent, Unknown]);
    for engine in engines {
        for row in states {
            for awaiting in [false, true] {
                for replaced in [false, true] {
                    let ended = matches!(row, S::Completed | S::Terminated);
                    let want = ended || (!awaiting && !replaced && engine == Held(row));
                    assert_eq!(
                        owner_row_servable(row, awaiting, replaced, engine),
                        want,
                        "row={row:?} awaiting={awaiting} replaced={replaced} engine={engine:?}"
                    );
                }
            }
        }
    }
}

/// #4616: every other member is asked once, the leader first, and never this
/// node or the owner that just failed to answer.
#[test]
fn instance_read_fallbacks_ask_the_leader_first_then_every_other_member() {
    let f = instance_read_fallbacks;
    assert_eq!(f(&[0, 1, 2], 1, 0, Some(2)), [2]);
    // Leadership moved here: the previous leader may still hold the shell.
    assert_eq!(f(&[0, 1, 2], 1, 0, Some(1)), [2]);
    assert_eq!(f(&[0, 1, 2], 1, 0, None), [2]);
    // A stale view that still names the lost owner does not ask it again.
    assert_eq!(f(&[0, 1, 2], 1, 0, Some(0)), [2]);
    assert_eq!(f(&[0, 1, 2, 3, 4], 1, 0, Some(4)), [4, 2, 3]);
    assert!(f(&[0], 1, 0, None).is_empty());
}

fn one_partition_server() -> ServerImpl {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://127.0.0.1:1".into()],
        num_partitions: 1,
        replication_factor: 1,
        observers: Vec::new(),
    });
    build_server_in_memory(vec![Journal::in_memory_partition(0)], topology)
}

fn process(id: &str, wait: bool) -> ProcessDefinition {
    let b = ProcessBuilder::new(id).start_event("s").end_event("e");
    let b = if wait {
        b.user_task("wait")
            .connect("s", "wait")
            .connect("wait", "e")
    } else {
        b.connect("s", "e")
    };
    b.build().expect("valid process")
}

fn created(instance_key: u64, process_id: &str) -> Event {
    Event::ProcessInstanceCreated {
        instance_key,
        process_id: process_id.to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 1_700_000_000_000,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 10,
        version: 1,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }
}

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..3000 {
        if ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for: {what}");
}

/// A running instance `W` and a completed one `I` on partition 0, with the
/// read model rebuilt to hold only their creations: the restarting owner's
/// shard mid-backlog, which has projected `I`'s creation but not yet its
/// completion, while the engine has already completed it.
async fn owner_mid_backlog() -> (ServerImpl, u64, u64) {
    let server = one_partition_server();
    let mut names = std::collections::HashMap::new();
    names.insert("waiting".to_string(), "waiting.bpmn".to_string());
    names.insert("instant".to_string(), "instant.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![process("waiting", true), process("instant", false)],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");
    let create = async |id: &str| {
        server
            .create_for_stream(Some(id.into()), None, std::collections::BTreeMap::new())
            .await
            .expect("create the instance")
            .0
    };
    let running = create("waiting").await;
    let done = create("instant").await;
    let row = |k| server.store.process_instance(k).map(|r| r.state);
    eventually("the completion projects", || {
        row(done) == Some(S::Completed)
    })
    .await;
    eventually("the running instance projects", || {
        row(running) == Some(S::Active)
    })
    .await;
    let shard = &server.store.shards()[0].1;
    shard.reset().expect("reset the shard");
    shard
        .export(&[&created(running, "waiting"), &created(done, "instant")])
        .expect("project the creations");
    assert_eq!(row(done), Some(S::Active), "the backlog's stale ACTIVE row");
    (server, running, done)
}

async fn get(server: &ServerImpl, key: u64) -> apis::process_instance::GetProcessInstanceResponse {
    let path = models::GetProcessInstancePathParams {
        process_instance_key: key.to_string(),
    };
    server
        .get_process_instance_impl(&path)
        .await
        .expect("the get answers")
}

fn state_of(body: &Option<serde_json::Value>) -> Option<&str> {
    body.as_ref()?.get("state")?.as_str()
}

/// The ordering behind #4502, forced deterministically: the hosted Raft
/// member has caught up (it leads its own group) and its engine has completed
/// `I`, but the read model still holds `I`'s creation. The owner must answer
/// unavailable for `I` (so a survivor's gateway falls back to its replica),
/// never ACTIVE, and keeps serving the genuinely running `W`.
#[tokio::test]
async fn caught_up_owner_never_serves_an_active_row_its_engine_completed() {
    use apis::process_instance::GetProcessInstanceResponse as Resp;

    use crate::falcon::ReadKind;

    let (server, running, done) = owner_mid_backlog().await;
    let engine = server.engine_handle_for(0).expect("partition 0 engine");
    let part = crate::raft::RaftPartition::bootstrap_single(0, 0, "n0".into(), engine)
        .await
        .expect("single-voter group");
    server.raft_registry().insert(Arc::new(part));
    let part = server.raft_registry().get(0).expect("registered");
    eventually("the member catches up", || !part.awaiting_leader_state()).await;

    for kind in [ReadKind::ProcessInstance, ReadKind::ProcessInstanceHistory] {
        let (status, body) = server.read_by_key_owner(kind, done).await;
        assert_eq!(
            (status, state_of(&body)),
            (503, None),
            "{kind:?}: a completed instance never reads ACTIVE"
        );
        let (status, body) = server.read_by_key_owner(kind, running).await;
        assert_eq!((status, state_of(&body)), (200, Some("ACTIVE")), "{kind:?}");
    }
    match get(&server, done).await {
        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p) => {
            assert_eq!(p.status, 503, "{p:?}");
        }
        other => panic!("a completed instance never reads ACTIVE: {other:?}"),
    }
    match get(&server, running).await {
        Resp::Status200_TheProcessInstanceIsSuccessfullyReturned(r) => {
            assert_eq!(r.state, models::ProcessInstanceStateEnum::Active);
        }
        other => panic!("the running instance is served: {other:?}"),
    }
}

/// A restarting owner whose member still awaits its leader's state cannot
/// confirm any ACTIVE row: its engine itself may lag the committed log.
#[tokio::test]
async fn owner_awaiting_its_leader_serves_no_active_row() {
    use crate::falcon::ReadKind;

    let (server, running, done) = owner_mid_backlog().await;
    let engine = server.engine_handle_for(0).expect("partition 0 engine");
    // Never formed: no leader has told it the commit index.
    let part =
        crate::raft::RaftPartition::bootstrap_member(0, 0, engine, server.raft_transport(), None)
            .await
            .expect("host an unformed member");
    assert!(part.awaiting_leader_state());
    server.raft_registry().insert(Arc::new(part));
    for key in [done, running] {
        assert_eq!(
            server
                .read_by_key_owner(ReadKind::ProcessInstance, key)
                .await,
            (503, None)
        );
    }
}

/// #4503 review: during a restart Raft bootstrap registers the member
/// asynchronously while HTTP already serves. A replicated owner without its
/// member cannot confirm an ACTIVE row, so it answers unavailable rather
/// than letting the guard pass the stale backlog row.
#[tokio::test]
async fn replicated_owner_without_its_member_serves_no_active_row() {
    use crate::falcon::ReadKind;

    let (mut server, running, done) = owner_mid_backlog().await;
    server.raft_configured = true;
    assert!(server.raft_registry().get(0).is_none());
    for kind in [ReadKind::ProcessInstance, ReadKind::ProcessInstanceHistory] {
        for key in [done, running] {
            assert_eq!(server.read_by_key_owner(kind, key).await, (503, None));
        }
    }
}

/// #4503 review: the catch-up latch tolerates a committed but unapplied
/// entry, so a caught-up member must still prove a leader-confirmed apply
/// position per read. With that barrier failing (modelling an unapplied
/// completion), the owner serves no ACTIVE row even though its engine
/// still runs the instance; terminal rows are unaffected.
#[tokio::test]
async fn caught_up_owner_without_a_read_barrier_serves_no_active_row() {
    use crate::falcon::ReadKind;

    let (server, running, done) = owner_mid_backlog().await;
    let engine = server.engine_handle_for(0).expect("partition 0 engine");
    let part = crate::raft::RaftPartition::bootstrap_single(0, 0, "n0".into(), engine)
        .await
        .expect("single-voter group");
    server.raft_registry().insert(Arc::new(part));
    let part = server.raft_registry().get(0).expect("registered");
    eventually("the member catches up", || !part.awaiting_leader_state()).await;
    assert_eq!(
        server
            .read_by_key_owner(ReadKind::ProcessInstance, running)
            .await
            .0,
        200,
        "the barrier passes on a confirmed leader"
    );
    server
        .owned_partitions_raft_fence_fault
        .store(true, std::sync::atomic::Ordering::SeqCst);
    for kind in [ReadKind::ProcessInstance, ReadKind::ProcessInstanceHistory] {
        for key in [done, running] {
            assert_eq!(server.read_by_key_owner(kind, key).await, (503, None));
        }
    }
}

/// #4503 review: a receiver rebuild between the apply barrier and the engine
/// lookup retires the member that passed the barrier and reuses its engine
/// under an empty log. Each step of that rebuild, forced in order after the
/// barrier passed, must reject the row although the engine reads ACTIVE.
#[tokio::test]
async fn member_rebuilt_after_the_read_barrier_serves_no_active_row() {
    let (server, running, _done) = owner_mid_backlog().await;
    let engine = server.engine_handle_for(0).expect("partition 0 engine");
    let part = crate::raft::RaftPartition::bootstrap_single(0, 0, "n0".into(), engine.clone())
        .await
        .expect("single-voter group");
    server.raft_registry().insert(Arc::new(part));
    let fenced = server.raft_registry().get(0).expect("registered");
    eventually("the member catches up", || !fenced.awaiting_leader_state()).await;
    server
        .partition_raft_fence(0, true, ENGINE_HEALTH_PROBE_BOUND)
        .await
        .expect("the barrier passes");
    assert!(
        server
            .fenced_member_confirms_row(0, &fenced, running, S::Active, None)
            .await,
        "an undisturbed member confirms the row"
    );

    // Replaced: another member over the same engine is installed while the
    // fenced one is still live.
    let successor =
        crate::raft::RaftPartition::bootstrap_member(0, 0, engine, server.raft_transport(), None)
            .await
            .expect("host the replacement receiver");
    server.raft_registry().insert(Arc::new(successor));
    assert!(!fenced.awaiting_leader_state());
    assert!(
        !server
            .fenced_member_confirms_row(0, &fenced, running, S::Active, None)
            .await,
        "a replaced member confirms nothing"
    );

    // Retired: the fenced member is shut down but still installed, as it is
    // while the rebuild resolves the engine.
    server.raft_registry().insert(fenced.clone());
    drop(fenced.retire().await.expect("the member retires"));
    assert!(
        !server
            .fenced_member_confirms_row(0, &fenced, running, S::Active, None)
            .await,
        "a retired member confirms nothing"
    );
}

/// #4706 review: a non-ACTIVE replica answer is served only by the member
/// that took the leader-confirmed fence, still installed and caught up, and
/// only when the fence produced a read index (a legacy leader's excuse does
/// not prove a committed resume was applied).
#[test]
fn replica_answer_servable_requires_the_fenced_member_and_a_read_index() {
    for replaced in [false, true] {
        for awaiting in [false, true] {
            for excused in [false, true] {
                assert_eq!(
                    replica_answer_servable(replaced, awaiting, excused),
                    !replaced && !awaiting && !excused
                );
            }
        }
    }
}

/// #4706 review: only a transport failure marks an owner down for the rest
/// of a multi-read request; a status it answered for one key does not.
#[test]
fn owner_is_down_only_after_a_transport_failure() {
    assert!(owner_down_after(false));
    assert!(!owner_down_after(true));
}

/// #4706 review: the member is captured before the fence; a successor
/// installed after it confirms nothing for the captured member, for a
/// non-ACTIVE row as for an ACTIVE one.
#[tokio::test]
async fn successor_installed_after_the_fence_serves_no_replica_row() {
    let (server, running, _done) = owner_mid_backlog().await;
    let engine = server.engine_handle_for(0).expect("partition 0 engine");
    let part = crate::raft::RaftPartition::bootstrap_single(0, 0, "n0".into(), engine.clone())
        .await
        .expect("single-voter group");
    server.raft_registry().insert(Arc::new(part));
    let fenced = server.raft_registry().get(0).expect("registered");
    eventually("the member catches up", || !fenced.awaiting_leader_state()).await;
    server
        .partition_raft_fence(0, true, ENGINE_HEALTH_PROBE_BOUND)
        .await
        .expect("the barrier passes");
    // A terminal row is evicted from the engine, so the non-ACTIVE variant
    // is the ACTIVE chain relabelled: only `chain[0].state` steers the check.
    let active = server
        .process_instance_lookup_from_replica(running)
        .await
        .expect("lookup")
        .expect("held");
    let mut terminal = active.clone();
    terminal[0].state = S::Completed;
    for chain in [active.clone(), terminal.clone()] {
        assert!(
            server
                .fenced_replica_chain(0, &fenced, running, None, chain)
                .await
                .is_some(),
            "an undisturbed member serves its row"
        );
    }
    let successor =
        crate::raft::RaftPartition::bootstrap_member(0, 0, engine, server.raft_transport(), None)
            .await
            .expect("host the replacement receiver");
    server.raft_registry().insert(Arc::new(successor));
    for chain in [active, terminal] {
        assert!(
            server
                .fenced_replica_chain(0, &fenced, running, None, chain)
                .await
                .is_none(),
            "a successor's row is never served on the predecessor's fence"
        );
    }
}

/// #4919: an owner whose read model lags the resumption of suspended
/// instances. `S` is suspended in the engine too; `R` was resumed,
/// and `C` resumed and cancelled, after the suspension its row still shows.
async fn owner_behind_suspended_rows() -> (ServerImpl, u64, [u64; 2]) {
    let (server, suspended, _done) = owner_mid_backlog().await;
    let create = async || {
        server
            .create_for_stream(
                Some("waiting".into()),
                None,
                std::collections::BTreeMap::new(),
            )
            .await
            .expect("create the instance")
            .0
    };
    let (resumed, cancelled) = (create().await, create().await);
    for key in [suspended, resumed, cancelled] {
        assert!(matches!(
            server.suspend_instance_core(key, None).await,
            TransitionInstanceOutcome::Ok
        ));
    }
    // Only an ACTIVE instance can be cancelled, so `C` is resumed first.
    for key in [resumed, cancelled] {
        assert!(matches!(
            server.resume_instance_core(key, None).await,
            TransitionInstanceOutcome::Ok
        ));
    }
    assert!(matches!(
        server.cancel_instance_core(cancelled, None).await,
        CancelInstanceOutcome::Canceled
    ));
    let row = |k| server.store.process_instance(k).map(|r| r.state);
    eventually("every command projects", || {
        row(suspended) == Some(S::Suspended)
            && row(resumed) == Some(S::Active)
            && row(cancelled) == Some(S::Terminated)
    })
    .await;
    let shard = &server.store.shards()[0].1;
    shard.reset().expect("reset the shard");
    for key in [suspended, resumed, cancelled] {
        shard
            .export(&[
                &created(key, "waiting"),
                &Event::ProcessInstanceSuspended {
                    instance_key: key,
                    at: 1_700_000_000_001,
                },
            ])
            .expect("project the suspension");
        assert_eq!(row(key), Some(S::Suspended));
    }
    (server, suspended, [resumed, cancelled])
}

/// #4919: a SUSPENDED row is confirmed like an ACTIVE one. A row behind a
/// resumption or a cancellation is unavailable; a current one is served.
#[tokio::test]
async fn caught_up_owner_never_serves_a_suspended_row_its_engine_left() {
    use apis::process_instance::GetProcessInstanceResponse as Resp;

    use crate::falcon::ReadKind;

    let (server, suspended, stale) = owner_behind_suspended_rows().await;
    let engine = server.engine_handle_for(0).expect("partition 0 engine");
    let part = crate::raft::RaftPartition::bootstrap_single(0, 0, "n0".into(), engine)
        .await
        .expect("single-voter group");
    server.raft_registry().insert(Arc::new(part));
    let part = server.raft_registry().get(0).expect("registered");
    eventually("the member catches up", || !part.awaiting_leader_state()).await;

    let kinds = [ReadKind::ProcessInstance, ReadKind::ProcessInstanceHistory];
    for kind in kinds {
        for key in stale {
            assert_eq!(
                server.read_by_key_owner(kind, key).await,
                (503, None),
                "{kind:?}: a row behind its engine is never served"
            );
        }
        let (status, body) = server.read_by_key_owner(kind, suspended).await;
        assert_eq!(
            (status, state_of(&body)),
            (200, Some("SUSPENDED")),
            "{kind:?}"
        );
    }
    for key in stale {
        match get(&server, key).await {
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p) => {
                assert_eq!(p.status, 503, "{p:?}");
            }
            other => panic!("a row behind its engine is never served: {other:?}"),
        }
    }
    match get(&server, suspended).await {
        Resp::Status200_TheProcessInstanceIsSuccessfullyReturned(r) => {
            assert_eq!(r.state, models::ProcessInstanceStateEnum::Suspended);
        }
        other => panic!("the suspended instance is served: {other:?}"),
    }

    // `TERMINATING` reads as TERMINATED over REST, but it has not ended either:
    // a row seeded from a snapshot in that state is behind the engine that has
    // since finished the cancellation.
    let cancelled = stale[0];
    let engine = server.engine_handle_for(0).expect("partition 0 engine");
    let mut snapshot = engine.with(|j| j.engine().state().clone()).await;
    let instance = snapshot.instances.get_mut(&cancelled).expect("resident");
    instance.state = S::Terminating;
    assert!(matches!(
        server.cancel_instance_core(cancelled, None).await,
        CancelInstanceOutcome::Canceled
    ));
    let row = || server.store.process_instance(cancelled).map(|r| r.state);
    eventually("the cancellation projects", || row() == Some(S::Terminated)).await;
    let shard = &server.store.shards()[0].1;
    shard.reset().expect("reset the shard");
    shard.seed_from_engine_state(&snapshot).expect("seed");
    assert_eq!(row(), Some(S::Terminating));
    for kind in kinds {
        let answer = server.read_by_key_owner(kind, cancelled).await;
        assert_eq!(answer, (503, None), "{kind:?}: TERMINATING");
    }

    // Without a leader-confirmed position no SUSPENDED row is served either.
    server
        .owned_partitions_raft_fence_fault
        .store(true, std::sync::atomic::Ordering::SeqCst);
    for kind in kinds {
        assert_eq!(server.read_by_key_owner(kind, suspended).await, (503, None));
    }
}
