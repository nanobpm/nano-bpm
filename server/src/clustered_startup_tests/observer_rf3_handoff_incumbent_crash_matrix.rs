//! #4475: incumbent-side crash-point matrix for the leader-durable hand-off
//! (#4303).
//!
//! `observer_rf3_handoff_crash_matrix.rs` (#4404) crashes only the
//! requester, with an in-memory incumbent and a voting role taken by
//! `initialize`. This matrix runs the transfer between two DURABLE members:
//!
//! - the incumbent is the sole voter of a partition on its own durable log
//!   and holds committed application entries, compacted into a snapshot so
//!   the requester can only catch up through a real snapshot install;
//! - the vote moves with a real `change_voters_to([requester])`;
//! - at each transition both participants crash (their cores stop and every
//!   in-memory engine is dropped), then both are recovered from their durable
//!   directories alone.
//!
//! At every checkpoint exactly one member can resume the voting lineage: the
//! incumbent before the transfer commits, the requester from then on (never
//! both, never neither). The resumer leads, holds every committed
//! application payload, and its lineage still commits; the other member
//! never leads.
//!
//! Every crash is a JOINED shutdown ([`crate::raft::RaftPartition::crash`],
//! #4497): it halts and joins the member's in-flight state-machine work
//! (applies, detached snapshot builds, installs), so nothing from a crashed
//! member publishes into a directory its recovered successor has open.
//! `SnapshotInstalling` crashes while the install is provably in flight: the
//! receiver is parked on a test-only install barrier after deserializing the
//! body and before publishing it, and both participants crash there.

use super::*;

/// The hand-off transitions a crash can follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum CrashPoint {
    /// The requester durably reserved the hand-off epoch.
    Reservation,
    /// The requester rebuilt its receiver on an empty durable log.
    DurableRebuild,
    /// The requester is mid-install: parked on the install barrier after
    /// receiving and deserializing the snapshot, before publishing it.
    SnapshotInstalling,
    /// The requester installed the incumbent's snapshot and caught up.
    SnapshotInstalled,
    /// The incumbent persisted the hand-off epoch; `change_voters_to` has
    /// not run yet.
    BeforeConfirmation,
    /// `change_voters_to([requester])` committed.
    Confirmation,
    /// The requester leads the transferred lineage and both sides recorded
    /// the hand-off epoch.
    Released,
}

const CRASH_POINTS: [CrashPoint; 7] = [
    CrashPoint::Reservation,
    CrashPoint::DurableRebuild,
    CrashPoint::SnapshotInstalling,
    CrashPoint::SnapshotInstalled,
    CrashPoint::BeforeConfirmation,
    CrashPoint::Confirmation,
    CrashPoint::Released,
];

const P: u64 = 0;
const INCUMBENT: u64 = 0;
const REQUESTER: u64 = 1;
const EPOCH: u64 = 5;
const PAYLOADS: [&str; 3] = ["incumbent-a", "incumbent-b", "incumbent-c"];

type DeployedProcessT = nanobpmn_engine_core::DeployedProcess;

impl CrashPoint {
    /// Whether the vote has moved to the requester at this point.
    fn transferred(self) -> bool {
        self >= CrashPoint::Confirmation
    }
}

struct Pair {
    nodes: Vec<ServerImpl>,
    urls: Vec<String>,
    handles: Vec<tokio::task::JoinHandle<()>>,
    dirs: Vec<tempfile::TempDir>,
    roots: Vec<tempfile::TempDir>,
}

/// Two leader-durable members with real peer transports; neither hosts `P`.
async fn boot_pair() -> Pair {
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..2u32 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let urls: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();
    let mut nodes: Vec<ServerImpl> = (0..2u32)
        .map(|node_id| {
            let topology = cluster::Topology::genesis(cluster::ClusterSettings {
                node_id,
                peers: urls.clone(),
                num_partitions: 2,
                replication_factor: 1,
                observers: vec![],
            });
            let journals: Vec<Journal> = topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect();
            build_server_in_memory(journals, topology)
        })
        .collect();
    for node in &mut nodes {
        node.replication_mode = ReplicationMode::LeaderDurable;
    }
    let mut handles = Vec::new();
    for server in &nodes {
        let listener = listeners.remove(0);
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        handles.push(tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        }));
    }
    let dirs = (0..2)
        .map(|_| tempfile::tempdir().expect("raft log dir"))
        .collect();
    let roots: Vec<tempfile::TempDir> = (0..2)
        .map(|_| tempfile::tempdir().expect("promotion root"))
        .collect();
    for (node, root) in nodes.iter().zip(&roots) {
        set_promotion_root(node, root.path());
    }
    Pair {
        nodes,
        urls,
        handles,
        dirs,
        roots,
    }
}

/// Hosts `P` on `node` from `dir` with a fresh in-memory engine: a process
/// start, so the state machine is rebuilt from the durable log and snapshot
/// alone. A directory holding a published snapshot resumes as a hand-off
/// target (from that snapshot), as production does.
async fn host(node: &ServerImpl, dir: &std::path::Path) -> Arc<crate::raft::RaftPartition> {
    let part = host_isolated(node, dir).await;
    node.raft_registry().insert(part.clone());
    part
}

/// [`host`] without registering the core with the peer server: inbound Raft
/// RPCs for `P` find no group on this node, and its own outbound RPCs reach a
/// peer that has none registered either, so a recovered core is fenced from
/// the other participant until [`ServerImpl::raft_registry`] registers it.
async fn host_isolated(
    node: &ServerImpl,
    dir: &std::path::Path,
) -> Arc<crate::raft::RaftPartition> {
    let me = u64::from(node.engine.topology().node_id);
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(P), P, None);
    if me == REQUESTER && crate::raft::durable_snapshot_index(dir).is_some() {
        crate::raft::RaftPartition::bootstrap_handoff_target_member(
            me,
            P,
            engine,
            node.raft_transport(),
            dir.to_path_buf(),
        )
        .await
        .expect("host a durable hand-off target")
        .publish(|_| {}, || false)
        .await
        .expect("published")
    } else {
        crate::raft::RaftPartition::bootstrap_member(
            me,
            P,
            engine,
            node.raft_transport(),
            Some(dir.to_path_buf()),
        )
        .await
        .map(Arc::new)
        .expect("host a durable member")
    }
}

fn applied_index(part: &crate::raft::RaftPartition) -> Option<u64> {
    part.raft
        .metrics()
        .borrow_watched()
        .last_applied
        .map(|l| l.index)
}

async fn holds_payloads(part: &crate::raft::RaftPartition, ids: &[&str]) -> bool {
    deployed(part, ids).await.iter().all(Option::is_some)
}

/// The full deployed definitions (key, version, deployment and the
/// executable definition) of `ids` on `part`, in order.
async fn deployed(
    part: &crate::raft::RaftPartition,
    ids: &[&str],
) -> Vec<Option<DeployedProcessT>> {
    let ids: Vec<String> = ids.iter().map(|s| (*s).to_string()).collect();
    part.sm_engine()
        .with(move |j| {
            ids.iter()
                .map(|id| j.state().processes.get(id.as_str()).cloned())
                .collect()
        })
        .await
}

/// The committed payloads as originally applied: every definition is present
/// and equals the one its `deploy_cmd` proposed.
async fn original_payloads(part: &crate::raft::RaftPartition) -> Vec<Option<DeployedProcessT>> {
    let originals = deployed(part, &PAYLOADS).await;
    for (id, d) in PAYLOADS.iter().zip(&originals) {
        let Command::DeployProcess(expected) = deploy_cmd(id) else {
            unreachable!("deploy_cmd builds a deployment")
        };
        assert_eq!(
            d.as_ref().map(|d| &d.definition),
            Some(&expected),
            "setup: {id} applied as proposed"
        );
    }
    originals
}

/// The durable hand-off intent (adoption record entry) of `P` on member `i`.
fn handoff_intent(pair: &Pair, i: u64) -> Option<crate::adopted_lineage::AdoptedPartition> {
    crate::adopted_lineage::read_record(pair.roots[i as usize].path())
        .expect("readable adoption record")
        .and_then(|r| r.of(P))
}

fn formed_epoch(node: &ServerImpl) -> Option<u64> {
    let marker = node.formed_epoch_marker(P)?;
    std::fs::read_to_string(marker).ok()?.trim().parse().ok()
}

/// Drives the hand-off up to and including `stop`; returns the incumbent's
/// committed application index and its committed payloads as applied.
async fn drive_to(pair: &Pair, stop: CrashPoint) -> (u64, Vec<Option<DeployedProcessT>>) {
    let (incumbent, requester) = (&pair.nodes[0], &pair.nodes[1]);
    let inc = host(incumbent, pair.dirs[0].path()).await;
    let mut members = std::collections::BTreeMap::new();
    members.insert(INCUMBENT, openraft::BasicNode::new(pair.urls[0].clone()));
    inc.initialize(members)
        .await
        .expect("form the incumbent lineage");
    assert!(
        inc.wait_for_self_leadership(std::time::Duration::from_secs(10))
            .await
            .expect("raft core running"),
        "the incumbent leads"
    );
    for id in PAYLOADS {
        inc.propose(deploy_cmd(id), 1_000).await.expect("commit");
    }
    let committed = inc.compact_to_applied(10_000).await.expect("snapshot");
    // The incumbent's snapshot build is published before any crash point, so
    // no detached build can still write into its directory after the crash.
    assert!(
        crate::raft::durable_snapshot_index(pair.dirs[0].path()).is_some_and(|i| i >= committed),
        "the incumbent's snapshot is published"
    );
    let originals = original_payloads(&inc).await;

    // The production reservation: it durably records the epoch AND the
    // hand-off intent (the adoption pin) the requester boots under.
    let reserved = requester
        .reserve_handoff_epoch(P, EPOCH, Some(INCUMBENT))
        .expect("reserve");
    assert_eq!(reserved, EPOCH, "the offered epoch is reserved");
    assert!(
        handoff_intent(pair, REQUESTER).is_some_and(|e| e.handoff_reserved),
        "the reservation records the durable hand-off intent"
    );
    if stop == CrashPoint::Reservation {
        return (committed, originals);
    }
    let receiver = host(requester, pair.dirs[1].path()).await;
    assert!(receiver.has_durable_log(), "the receiver is durable");
    receiver
        .ensure_fresh_receiver_state()
        .await
        .expect("the receiver starts empty");
    if stop == CrashPoint::DurableRebuild {
        return (committed, originals);
    }
    let barrier = crate::raft::InstallBarrier::new();
    if stop == CrashPoint::SnapshotInstalling {
        receiver.arm_install_barrier_for_test(barrier.clone());
    }
    inc.add_learner(REQUESTER, openraft::BasicNode::new(pair.urls[1].clone()))
        .await
        .expect("add the requester as a learner");
    if stop == CrashPoint::SnapshotInstalling {
        // The crash lands while the install is in flight: the receiver holds
        // the deserialized body and has published nothing.
        tokio::time::timeout(std::time::Duration::from_secs(30), barrier.reached())
            .await
            .expect("the requester's install reaches the barrier");
        assert!(
            crate::raft::durable_snapshot_index(pair.dirs[1].path()).is_none(),
            "the parked install has published nothing"
        );
        assert!(
            applied_index(&receiver).is_none_or(|a| a < committed),
            "the parked install has not been applied"
        );
        return (committed, originals);
    }
    assert!(
        eventually(|| applied_index(&receiver).is_some_and(|a| a >= committed)).await,
        "the requester catches up"
    );
    let snapshot = receiver.raft.metrics().borrow_watched().snapshot;
    assert!(
        snapshot.is_some_and(|s| s.index >= committed),
        "the requester caught up through a snapshot install: {snapshot:?}"
    );
    assert!(
        crate::raft::durable_snapshot_index(pair.dirs[1].path()).is_some(),
        "the installed snapshot is durable"
    );
    assert_eq!(
        deployed(&receiver, &PAYLOADS).await,
        originals,
        "installed payloads"
    );
    if stop == CrashPoint::SnapshotInstalled {
        return (committed, originals);
    }
    incumbent
        .note_assigned_promotion_epoch(P, EPOCH)
        .expect("persist the hand-off epoch");
    if stop == CrashPoint::BeforeConfirmation {
        return (committed, originals);
    }
    inc.change_voters_to(vec![REQUESTER])
        .await
        .expect("transfer the vote");
    if stop == CrashPoint::Confirmation {
        return (committed, originals);
    }
    assert!(
        receiver
            .wait_for_self_leadership(std::time::Duration::from_secs(10))
            .await
            .expect("raft core running"),
        "the requester leads the transferred lineage"
    );
    // The production completion: it records the epoch and retires the
    // reservation and its durable adoption pin.
    requester.handle_handoff_complete(P, EPOCH, REQUESTER).await;
    assert!(
        handoff_intent(pair, REQUESTER).is_none(),
        "the completion retires the durable hand-off intent"
    );
    (committed, originals)
}

/// Crashes both participants with a joined shutdown: every core stops, its
/// in-flight state-machine work is halted and joined, and it is dropped with
/// its in-memory engine; only the durable directories survive.
async fn crash_both(pair: &Pair) {
    for node in &pair.nodes {
        if let Some(part) = node.raft_registry().get(P) {
            part.crash().await.expect("a joined crash");
            node.raft_registry().remove_for_test(P);
        }
    }
}

async fn crash_at(point: CrashPoint) {
    let pair = boot_pair().await;
    let (committed, originals) = drive_to(&pair, point).await;
    crash_both(&pair).await;
    if point == CrashPoint::SnapshotInstalling {
        // The crash joined the parked install and refused its publication:
        // the requester's directory holds no recovery point.
        assert!(
            crate::raft::durable_snapshot_index(pair.dirs[1].path()).is_none(),
            "{point:?}: the crashed install published nothing"
        );
    }

    // Recover both participants from disk, fenced from each other until their
    // disk-recovered roles and payloads are checked: a reconnect could
    // otherwise repair a stale recovered membership before it is sampled.
    let inc = host_isolated(&pair.nodes[0], pair.dirs[0].path()).await;
    let req = if point >= CrashPoint::DurableRebuild {
        Some(host_isolated(&pair.nodes[1], pair.dirs[1].path()).await)
    } else {
        assert!(
            std::fs::read_dir(pair.dirs[1].path())
                .expect("dir")
                .next()
                .is_none(),
            "{point:?}: no requester log before the durable rebuild"
        );
        None
    };
    // The requester's reservation survives the crash.
    assert!(
        formed_epoch(&pair.nodes[1]).is_some_and(|e| e >= EPOCH),
        "{point:?}: the requester's reservation is durable"
    );
    // The durable hand-off intent survives every crash before the vote
    // moves, and is retired once the hand-off completes. At `Confirmation`
    // the requester may already have retired it on observing its voting
    // role, so either state is valid there.
    let intent = handoff_intent(&pair, REQUESTER).is_some();
    if point < CrashPoint::Confirmation {
        assert!(intent, "{point:?}: the durable hand-off intent survives");
    } else if point == CrashPoint::Released {
        assert!(!intent, "{point:?}: the completion retired the intent");
    }

    // Only a member whose recovered committed membership names it a voter
    // can resume the lineage. Wait for both cores to replay their log.
    let inc_votes = voting_role_after_replay(&inc, INCUMBENT).await;
    let req_votes = match &req {
        Some(r) => voting_role_after_replay(r, REQUESTER).await,
        None => false,
    };
    assert!(
        inc_votes != req_votes,
        "{point:?}: exactly one member resumes the voting lineage \
         (incumbent {inc_votes}, requester {req_votes})"
    );
    let (resumer, other, resumer_id) = if point.transferred() {
        assert!(
            req_votes,
            "{point:?}: the requester resumes after the transfer"
        );
        (
            req.clone().expect("requester"),
            Some(inc.clone()),
            REQUESTER,
        )
    } else {
        assert!(
            inc_votes,
            "{point:?}: the incumbent resumes before the transfer"
        );
        (inc.clone(), req.clone(), INCUMBENT)
    };

    assert!(
        resumer
            .wait_for_self_leadership(std::time::Duration::from_secs(10))
            .await
            .expect("raft core running"),
        "{point:?}: the resumer leads"
    );
    assert!(
        eventually(|| applied_index(&resumer).is_some_and(|a| a >= committed)).await,
        "{point:?}: the resumer re-applied the committed lineage"
    );
    assert_eq!(
        deployed(&resumer, &PAYLOADS).await,
        originals,
        "{point:?}: every committed payload is intact on the resumer"
    );

    // Reconnect, then check the resumed lineage still replicates and commits.
    pair.nodes[0].raft_registry().insert(inc.clone());
    if let Some(r) = &req {
        pair.nodes[1].raft_registry().insert(r.clone());
    }
    resumer
        .propose(deploy_cmd("after-recovery"), 2_000)
        .await
        .unwrap_or_else(|e| panic!("{point:?}: the resumed lineage commits: {e}"));
    assert!(
        holds_payloads(&resumer, &["after-recovery"]).await,
        "{point:?}: the new entry applied"
    );
    if let Some(other) = &other {
        let other_id = if resumer_id == INCUMBENT {
            REQUESTER
        } else {
            INCUMBENT
        };
        let m = other.raft.metrics().borrow_watched().clone();
        assert_ne!(
            m.current_leader,
            Some(other_id),
            "{point:?}: the non-resumer never leads"
        );
        assert!(
            !m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == other_id),
            "{point:?}: the non-resumer holds no vote"
        );
    }

    crash_both(&pair).await;
    for h in pair.handles {
        h.abort();
    }
    drop(pair.dirs);
    drop(pair.roots);
}

/// The committed voting role of a recovered core, once it has replayed its
/// durable log (its applied index covers its committed one).
async fn voting_role_after_replay(part: &crate::raft::RaftPartition, me: u64) -> bool {
    let committed = part
        .raft
        .with_raft_state(|s| s.local_committed().map(|l| l.index))
        .await
        .expect("a live core");
    assert!(
        eventually(|| committed.is_none_or(|c| applied_index(part).is_some_and(|a| a >= c))).await,
        "the recovered core replays its committed log"
    );
    crate::promoted_lineage_server::voting_role_evidence(part, me)
        .await
        .expect("a live core answers")
}

/// #4475, #4497: crash BOTH participants after every hand-off transition
/// (and mid snapshot install) between a
/// durable incumbent holding committed payloads and a durable requester that
/// catches up through a snapshot install; on recovery exactly one of them
/// resumes the voting lineage (the incumbent before `change_voters_to`
/// commits, the requester afterwards), with every committed payload intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_incumbent_and_requester_crash_at_any_step_leaves_exactly_one_resumer() {
    for point in CRASH_POINTS {
        crash_at(point).await;
    }
}
