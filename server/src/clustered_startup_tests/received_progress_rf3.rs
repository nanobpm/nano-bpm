//! #4773 review: a survivor is ranked by what it RECEIVED of the dead owner's
//! log, not by what its engine had applied of it when the owner died; and it
//! replaces no other survivor's copy before its own lineage is durable.

use super::*;

/// Keeps the engine actor of `node`'s partition 0 busy until the returned
/// sender is dropped: its Raft core goes on receiving, nothing is applied.
async fn pause_application(node: &ServerImpl) -> std::sync::mpsc::Sender<()> {
    let engine = node.engine_handle_for(0).expect("a replica engine");
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (entered, paused) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        engine
            .with(move |_| {
                entered.send(()).ok();
                released.recv().ok();
            })
            .await;
    });
    paused.await.expect("the engine is paused");
    release
}

/// The indexes `node`'s member of partition 0 has received and applied up to.
pub(super) fn progress(node: &ServerImpl) -> (Option<u64>, Option<u64>) {
    hosted_progress(node).expect("a member")
}

/// [`progress`], or `None` while `node` hosts no member of partition 0: a node
/// that joins a lineage takes its old member down first.
pub(super) fn hosted_progress(node: &ServerImpl) -> Option<(Option<u64>, Option<u64>)> {
    let part = node.raft_registry().get(0)?;
    let m = part.raft.metrics().borrow().clone();
    Some((m.last_log_index, m.last_applied.map(|l| l.index)))
}

pub(super) async fn eventually(mut cond: impl FnMut() -> bool) -> bool {
    for _ in 0..1_000 {
        if cond() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

/// Creates an instance on partition 0. Creates rotate over the partitions, and
/// one for a partition whose owner is cut off fails.
pub(super) async fn create(owner: &ServerImpl) -> u64 {
    for _ in 0..20 {
        let created = owner
            .create_for_stream(Some("intake".into()), None, Default::default())
            .await;
        match created {
            Ok((key, _)) if nanobpmn_engine_core::partition_of(key) == 0 => return key,
            _ => {}
        }
    }
    panic!("the owner acknowledged no create on partition 0");
}

pub(super) async fn holds_all(node: &ServerImpl, keys: &[u64]) -> bool {
    let keys = keys.to_vec();
    node.engine_handle_for(0)
        .expect("an engine")
        .with(move |journal| {
            let instances = &journal.engine().state().instances;
            keys.iter().all(|k| instances.contains_key(k))
        })
        .await
}

pub(super) fn leads(node: &ServerImpl, me: u64) -> bool {
    node.raft_registry()
        .get(0)
        .is_some_and(|part| part.raft.metrics().borrow().current_leader == Some(me))
}

/// Gives every node a data directory, so the lineage gate applies.
pub(super) async fn gate_lineages(nodes: [&ServerImpl; 3]) -> [tempfile::TempDir; 3] {
    let roots = [(); 3].map(|()| tempfile::tempdir().expect("tempdir"));
    for (node, root) in nodes.into_iter().zip(&roots) {
        *node
            .rebuild_depth_probe
            .promotion_data_root
            .lock()
            .expect("probe lock") = Some(root.path().to_path_buf());
        // Everything is hosted already: only reads the (empty) disk.
        node.read_lineages_at_boot(|_| false).await;
        node.settle_lineage_peers();
    }
    roots
}

pub(super) async fn shut_down(node: &ServerImpl) {
    for p in 0..3u64 {
        if let Some(part) = node.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
}

/// The owner dies. Nodes 1 and 2 applied the same prefix, and node 1 is first
/// in line, but node 2 received acknowledged writes its engine has not applied
/// yet. Node 1 must not take over: its announcement would replace node 2's
/// member, and with it the only copy of those writes. Node 2 applies them,
/// then leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_survivor_that_received_more_takes_over_with_all_of_it() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let _roots = gate_lineages([&node0, &node1, &node2]).await;
    let mut keys = vec![create(&node0).await];
    assert!(
        eventually(|| {
            let owner = progress(&node0);
            owner.0 == owner.1 && progress(&node1) == owner && progress(&node2) == owner
        })
        .await,
        "both survivors applied the same prefix"
    );
    let shared = progress(&node1);

    let paused = pause_application(&node2).await;
    node0.peers.fail_node(1).await;
    for _ in 0..10 {
        keys.push(create(&node0).await);
    }
    assert!(
        eventually(|| progress(&node2).0 == progress(&node0).0).await,
        "node 2 received every acknowledged write"
    );
    assert_eq!(progress(&node1), shared, "node 1 received none of them");
    assert_eq!(progress(&node2).1, shared.1, "node 2 applied none of them");

    shut_down(&node0).await;
    handles[0].abort();
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;

    let mut state1 = RecoveryState::default();
    let mut state2 = RecoveryState::default();
    for _ in 0..5 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        assert!(
            !leads(&node1, 1),
            "node 1 took over although node 2 received more"
        );
    }
    drop(paused);

    let mut promoted = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        assert!(!leads(&node1, 1), "the shorter copy never leads");
        if leads(&node2, 2) {
            promoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        promoted,
        "node 2 takes over: {}",
        node2.held_lineage_debug()
    );
    assert!(
        holds_all(&node2, &keys).await,
        "the new leader applied everything it had received"
    );
    keys.push(create(&node2).await);
    let mut converged = false;
    for _ in 0..500 {
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        if holds_all(&node1, &keys).await {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(converged, "node 1 follows and gets every write");

    for node in [&node1, &node2] {
        shut_down(node).await;
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// The owner's disk is lost, and node 1 takes over but cannot commit its new
/// lineage: its next restart would go back to what it held before, which is
/// nothing. Node 2 must keep its copy until node 1's is durable, whatever tells
/// it about the promotion: the announcement, the learner re-adds of later
/// ticks, the answer to a solicit, a hand-off or the lineage report.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_promotion_replaces_no_other_copy_until_it_is_durable() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let _roots = gate_lineages([&node0, &node1, &node2]).await;
    let mut keys = vec![create(&node0).await];
    assert!(
        eventually(|| {
            let owner = progress(&node0);
            owner.0 == owner.1 && progress(&node1) == owner && progress(&node2) == owner
        })
        .await,
        "both survivors applied the same prefix"
    );
    shut_down(&node0).await;
    handles[0].abort();
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;

    let commit_fails = node1.rebuild_depth_probe.fail_lineage_commit.clone();
    commit_fails.store(true, std::sync::atomic::Ordering::SeqCst);
    let copy = node2.raft_registry().get(0).expect("node 2's member");
    let mut state1 = RecoveryState::default();
    let mut state2 = RecoveryState::default();
    let mut promoted = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        if leads(&node1, 1) {
            promoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        promoted,
        "node 1 takes over: {}",
        node1.held_lineage_debug()
    );
    // Past the hold-down, so the re-adds of the recovery tick are due.
    for _ in 0..5 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node1.answer_promotion_solicit(2).await;
        node1
            .handle_handoff_request(
                0,
                2,
                node2.engine.topology().peer_addr(2).unwrap_or("").into(),
            )
            .await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let kept = node2.raft_registry().get(0).expect("node 2's member");
    assert!(
        std::sync::Arc::ptr_eq(&copy, &kept) && !copy.is_shutdown(),
        "node 2's copy was replaced before node 1's was durable"
    );
    assert!(holds_all(&node2, &keys).await, "node 2 still holds it all");
    assert_ne!(
        node2.promotion_register(0).map(|(_, leader)| leader),
        Some(1),
        "node 2 heard of no promotion"
    );
    assert!(!leads(&node2, 2), "nor does it lead beside node 1");
    let epoch = node1.promotion_register(0).expect("a promotion").0;

    let report = node1.replica_lineage_report(None).await;
    assert_eq!(report["partitions"]["0"]["leads"], false, "{report}");
    assert_eq!(report["partitions"]["0"]["forming"], true, "{report}");

    // The disk recovers: the same promotion goes on, without a restart.
    commit_fails.store(false, std::sync::atomic::Ordering::SeqCst);
    node1.leader_durable_recovery_tick(1, &mut state1).await;
    assert_eq!(node1.promotion_register(0), Some((epoch, 1)));
    keys.push(create(&node1).await);
    let mut converged = false;
    for _ in 0..500 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        if holds_all(&node2, &keys).await {
            converged = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(converged, "node 2 follows and gets every write");
    assert_eq!(node2.promotion_register(0), Some((epoch, 1)));
    let report = node1.replica_lineage_report(None).await;
    assert_eq!(report["partitions"]["0"]["leads"], true, "{report}");

    for node in [&node1, &node2] {
        shut_down(node).await;
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

async fn same_progress(nodes: [&ServerImpl; 3]) {
    assert!(
        eventually(|| {
            let first = progress(nodes[0]);
            first.0 == first.1 && nodes.iter().all(|n| progress(n) == first)
        })
        .await,
        "every node applied the same prefix"
    );
}

async fn forming(node: &ServerImpl) -> bool {
    node.replica_lineage_report(None).await["partitions"]["0"]["forming"] == true
}

/// Node 1 ranked itself first, then node 2 receives one more append of the old
/// leader. Node 1 must rank again once node 2 takes no more, and give up: its
/// announcement would replace the longer copy. An append that arrives after
/// node 2 was asked is refused, and the aborted attempt leaves nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_append_that_arrives_after_the_ranking_is_not_lost() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let _roots = gate_lineages([&node0, &node1, &node2]).await;
    let mut keys = vec![create(&node0).await];
    same_progress([&node0, &node1, &node2]).await;
    node0.peers.fail_node(1).await;
    node1.peers.fail_node(0).await;

    let view = node1.lineage_view().await.expect("the gate applies");
    assert!(node1.may_take_over(0, &view).await, "node 1 is first");
    let register = node1.promotion_register(0);
    keys.push(create(&node0).await);
    assert!(
        eventually(|| progress(&node2).0 == progress(&node0).0).await,
        "node 2 received the delayed append"
    );
    assert!(!node1.take_over(0, 0, false).await, "node 2 holds more");
    assert!(!leads(&node1, 1));
    assert_eq!(node1.promotion_register(0), register, "no epoch is claimed");
    assert!(!forming(&node1).await, "an aborted attempt is over");

    // Node 2 answered a promotion, so its answer stays true.
    let answered = progress(&node2).0;
    keys.push(create(&node0).await);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(
        progress(&node2).0,
        answered,
        "node 2 took an append after it had reported what it holds"
    );

    // The next tick sees that the attempt is over.
    let mut state2 = RecoveryState::default();
    node2.leader_durable_recovery_tick(1_000, &mut state2).await;
    assert!(
        eventually(|| progress(&node2).0 == progress(&node0).0).await,
        "node 2 takes replication again"
    );
    shut_down(&node0).await;
    handles[0].abort();
    node2.peers.fail_node(0).await;
    let mut state1 = RecoveryState::default();
    let mut promoted = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state1).await;
        node2.leader_durable_recovery_tick(1, &mut state2).await;
        assert!(!leads(&node1, 1), "the shorter copy never leads");
        if leads(&node2, 2) {
            promoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(promoted, "{}", node2.held_lineage_debug());
    assert!(holds_all(&node2, &keys).await, "every write is kept");

    for node in [&node1, &node2] {
        shut_down(node).await;
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// A promoted member that does not lead yet is elected by a later recovery
/// tick, while its lineage is still not durable. It must accept no write: a
/// crash goes back to the copy it replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_late_election_accepts_no_write_before_the_lineage_is_durable() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let _roots = gate_lineages([&node0, &node1, &node2]).await;
    create(&node0).await;
    same_progress([&node0, &node1, &node2]).await;
    shut_down(&node0).await;
    handles[0].abort();
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;
    node1
        .rebuild_depth_probe
        .fail_lineage_commit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut state = RecoveryState::default();
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state).await;
        if leads(&node1, 1) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let part = node1.raft_registry().get(0).expect("the promoted member");
    assert!(leads(&node1, 1) && part.proposals_held());

    // Back to where a promotion is whose election did not finish in time.
    part.raft.runtime_config().elect(false);
    let mut term = 50;
    while part.raft.metrics().borrow().current_leader.is_some() {
        term += 1;
        assert!(term < 1_000, "the member never lost its leadership");
        let last = part.raft.metrics().borrow().last_log_index.unwrap_or(0);
        let ahead = openraft::LogId::new(openraft::CommittedLeaderId::new(term, 2), last + 1);
        part.raft
            .vote(openraft::raft::VoteRequest::new(
                openraft::Vote::new(term, 2),
                Some(ahead),
            ))
            .await
            .expect("a vote");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut elected = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state).await;
        assert!(part.proposals_held(), "a write could be acknowledged");
        if leads(&node1, 1) {
            elected = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(elected, "a later tick elects it");
    let same = node1.raft_registry().get(0).expect("a member");
    assert!(std::sync::Arc::ptr_eq(&part, &same), "the same promotion");
    for _ in 0..6 {
        let created = node1
            .create_for_stream(Some("intake".into()), None, Default::default())
            .await;
        assert!(
            !matches!(created, Ok((key, _)) if nanobpmn_engine_core::partition_of(key) == 0),
            "a write the crash below discards was acknowledged"
        );
    }

    drop(same);
    part.crash().await.expect("a crash");
    let dir = node1.raft_member_dir(0).expect("its directory");
    assert_eq!(
        crate::self_promotion::stamped_epoch(&dir).expect("readable"),
        None,
        "a restart goes back to the copy it replaced"
    );
    for node in [&node1, &node2] {
        shut_down(node).await;
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// The owner returns with the same history while node 1 prepares its
/// promotion: it has no new member yet, let alone leads. The owner wins a tie,
/// so it must hear that a lineage is forming, and wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_returning_owner_does_not_lead_beside_a_promotion_in_preparation() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let _roots = gate_lineages([&node0, &node1, &node2]).await;
    // The owner's copy is on disk, and the others follow that lineage.
    node0.promote_partition(0, 1).await;
    let keys = vec![create(&node0).await];
    let mut followed = false;
    let mut states = [(); 3].map(|()| RecoveryState::default());
    for _ in 0..500 {
        for (node, state) in [&node0, &node1, &node2].into_iter().zip(&mut states) {
            node.leader_durable_recovery_tick(1, state).await;
        }
        let owner = progress(&node0);
        followed = owner.0 == owner.1 && progress(&node1) == owner && progress(&node2) == owner;
        if followed && holds_all(&node1, &keys).await {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(followed, "both survivors follow the durable lineage");

    let owner = node0.raft_registry().get(0).expect("the owner's member");
    owner.crash().await.expect("a crash");
    drop(owner);
    node0.raft_registry().remove_for_test(0);
    node0.promotion_epoch.lock().expect("register").remove(&0);
    node0.restart_lineage_gate();
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;

    let gate = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    *node1
        .rebuild_depth_probe
        .pause_promotion
        .lock()
        .expect("probe lock") = Some(gate.clone());
    let successor = node1.clone();
    let mut state1 = RecoveryState::default();
    state1.established.insert(0);
    let promotion = tokio::spawn(async move {
        while !leads(&successor, 1) {
            successor.leader_durable_recovery_tick(1, &mut state1).await;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(20), gate.0.notified())
        .await
        .expect("node 1 prepares its promotion");
    assert!(forming(&node1).await);

    node0.read_lineages_at_boot(|_| false).await;
    node0.settle_lineage_peers();
    let mut state0 = RecoveryState::default();
    for _ in 0..5 {
        node0.leader_durable_recovery_tick(1, &mut state0).await;
        assert!(!leads(&node0, 0), "two nodes lead the partition");
    }
    assert!(node0.lineage_held(0), "the owner waits");
    gate.1.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(20), promotion)
        .await
        .expect("node 1 leads")
        .expect("joined");
    for _ in 0..5 {
        node0.leader_durable_recovery_tick(1, &mut state0).await;
        assert!(!leads(&node0, 0), "two nodes lead the partition");
    }
    assert!(holds_all(&node1, &keys).await);

    for node in [&node0, &node1, &node2] {
        shut_down(node).await;
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

/// Tries to write to partition 0 of `node`: none may be acknowledged.
async fn assert_no_write_is_acknowledged(node: &ServerImpl) {
    for _ in 0..6 {
        let created = node
            .create_for_stream(Some("intake".into()), None, Default::default())
            .await;
        assert!(
            !matches!(created, Ok((key, _)) if nanobpmn_engine_core::partition_of(key) == 0),
            "a write that a restart discards was acknowledged"
        );
    }
}

/// A file in the copy node 1 held before it promoted itself.
const OLD_COPY: &str = "old-copy";

/// A process killed now restarts on the copy the promotion set aside, whole
/// and in place: the recovered member wrote only to the lineage that is dropped.
fn assert_a_restart_finds_the_old_copy(dir: &std::path::Path) {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).expect("mkdir");
        for entry in std::fs::read_dir(from).expect("read").flatten() {
            let to = to.join(entry.file_name());
            match entry.file_type().expect("a type").is_dir() {
                true => copy(&entry.path(), &to),
                false => drop(std::fs::copy(entry.path(), to).expect("copy")),
            }
        }
    }
    let killed = tempfile::tempdir().expect("tempdir");
    copy(dir.parent().expect("a parent"), killed.path());
    let dir = killed.path().join(dir.file_name().expect("a name"));
    let found = crate::self_promotion::inspect(&dir, false).expect("inspect");
    assert_eq!(found.kind, crate::self_promotion::LocalKind::Original);
    let old = std::fs::read_to_string(dir.join(OLD_COPY)).expect("the old copy");
    assert_eq!(old, "old");
    let again = crate::self_promotion::inspect(&dir, false).expect("inspect");
    assert_eq!(again, found, "nothing is left to undo");
}

/// Node 1 promoted itself but cannot commit its lineage. Its core shuts down
/// and is recovered in-process, on the directory a restart still discards. The
/// recovered member must accept no write and tell no peer that it leads, until
/// the stamp commits; then writes resume by themselves. `retried`: a takeover
/// attempted while the core was down gave up before the recovery.
async fn a_recovered_promotion_waits_for_its_stamp(retried: bool) {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let _roots = gate_lineages([&node0, &node1, &node2]).await;
    let mut keys = vec![create(&node0).await];
    same_progress([&node0, &node1, &node2]).await;
    // The members of this fixture are in memory: give node 1 an old copy.
    let old_copy = node1.raft_member_dir(0).expect("its directory");
    std::fs::create_dir_all(&old_copy).expect("mkdir");
    std::fs::write(old_copy.join(OLD_COPY), "old").expect("write");
    shut_down(&node0).await;
    handles[0].abort();
    node1.peers.fail_node(0).await;
    node2.peers.fail_node(0).await;
    let commit_fails = node1.rebuild_depth_probe.fail_lineage_commit.clone();
    commit_fails.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut state = RecoveryState::default();
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state).await;
        if leads(&node1, 1) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let promoted = node1.raft_registry().get(0).expect("the promoted member");
    assert!(leads(&node1, 1) && promoted.proposals_held());

    promoted.raft.shutdown().await.expect("a shutdown");
    if retried {
        node1.abort_promotion(0);
    }
    assert_eq!(node1.recover_shutdown_partitions_once().await, vec![0]);
    let recovered = node1.raft_registry().get(0).expect("a recovered member");
    assert!(!std::sync::Arc::ptr_eq(&promoted, &recovered));
    drop(promoted);
    assert!(recovered.proposals_held(), "published without the hold");
    assert!(
        eventually(|| leads(&node1, 1)).await,
        "the sole voter elects itself"
    );
    for _ in 0..5 {
        node1.leader_durable_recovery_tick(1, &mut state).await;
        assert!(recovered.proposals_held(), "a write could be acknowledged");
    }
    assert_no_write_is_acknowledged(&node1).await;
    assert!(forming(&node1).await, "no peer may follow it yet");
    let dir = node1.raft_member_dir(0).expect("its directory");
    assert_eq!(
        crate::self_promotion::stamped_epoch(&dir).expect("readable"),
        None,
        "a restart goes back to the copy it replaced"
    );
    assert_a_restart_finds_the_old_copy(&dir);

    commit_fails.store(false, std::sync::atomic::Ordering::SeqCst);
    let mut released = false;
    for _ in 0..200 {
        node1.leader_durable_recovery_tick(1, &mut state).await;
        if !recovered.proposals_held() {
            released = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(released, "writes resume once the lineage is durable");
    assert!(
        crate::self_promotion::stamped_epoch(&dir)
            .expect("readable")
            .is_some(),
        "never before the stamp"
    );
    let same = node1.raft_registry().get(0).expect("a member");
    assert!(std::sync::Arc::ptr_eq(&recovered, &same));
    assert!(!forming(&node1).await);
    keys.push(create(&node1).await);
    assert!(holds_all(&node1, &keys).await, "every write is kept");

    for node in [&node1, &node2] {
        shut_down(node).await;
    }
    for h in handles.drain(..) {
        h.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_promotion_recovered_in_process_accepts_no_write_before_its_stamp() {
    a_recovered_promotion_waits_for_its_stamp(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_promotion_recovered_after_a_failed_retry_accepts_no_write_before_its_stamp() {
    a_recovered_promotion_waits_for_its_stamp(true).await;
}

/// A member installed while a takeover is only reserved is held like any
/// other. When the attempt is given up, nothing will ever stamp it: the next
/// recovery tick lifts the hold, not an operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_member_installed_during_an_aborted_promotion_is_released() {
    let (node0, node1, node2, mut handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
    let _roots = gate_lineages([&node0, &node1, &node2]).await;
    create(&node0).await;
    same_progress([&node0, &node1, &node2]).await;
    let old = node1.raft_registry().get(0).expect("a member");
    old.raft.shutdown().await.expect("a shutdown");
    drop(old);
    node1.reserve_promotion_for_test(0);
    assert_eq!(node1.recover_shutdown_partitions_once().await, vec![0]);
    let member = node1.raft_registry().get(0).expect("a recovered member");
    assert!(member.proposals_held(), "the promotion is reserved");

    node1.abort_promotion(0);
    let mut state = RecoveryState::default();
    node1.leader_durable_recovery_tick(1_000, &mut state).await;
    let same = node1.raft_registry().get(0).expect("a member");
    assert!(std::sync::Arc::ptr_eq(&member, &same));
    assert!(!member.proposals_held(), "nothing would ever release it");

    for node in [&node0, &node1, &node2] {
        shut_down(node).await;
    }
    for h in handles.drain(..) {
        h.abort();
    }
}
