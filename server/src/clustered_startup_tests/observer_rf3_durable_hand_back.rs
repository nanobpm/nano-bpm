//! #4673: the operator hand-back between disk-backed nodes.
//!
//! The observer and voter 0 keep their Raft logs under a data root. Voter 0
//! returns, follows the promoted observer and takes every vote back. From then
//! on exactly one of the two may resume a partition after a restart: voter 0.

use super::*;

/// A disk-backed observer promoted over a lost voter 0, 1 and 2, with voter 0
/// back as its caught-up, disk-backed receiver. Each partition holds one
/// instance of the lost lineage and one the promoted observer acknowledged.
struct DurableHandBack {
    mode: ReplicationMode,
    /// `NANOBPMN_RECLAIM_HANDOFF` of the processes started by a restart.
    reclaim_via_handoff: bool,
    cluster: ServedCluster,
    voter_root: tempfile::TempDir,
    observer_root: tempfile::TempDir,
    /// The registers of the promotion.
    promoted: Vec<(u64, u64)>,
}

impl DurableHandBack {
    async fn start(mode: ReplicationMode) -> Self {
        Self::start_replicated(mode, 3).await
    }

    /// [`Self::start`] with [`start_served_cluster_replicated`]'s factor.
    async fn start_replicated(mode: ReplicationMode, replication_factor: u32) -> Self {
        let cluster = start_served_cluster_replicated(&[OBSERVER], mode, replication_factor).await;
        let nodes = &cluster.nodes;
        let observer = &nodes[OBSERVER as usize];
        let voter_root = tempfile::tempdir().expect("tempdir");
        let observer_root = tempfile::tempdir().expect("tempdir");
        assert!(
            eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
            "every partition elects a leader"
        );
        deploy_obs(&nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize]).await;
        for p in 0..3u64 {
            let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
            assert!(await_observer_learner(leader, p).await, "learns p{p}");
            create_obs_on(leader, p).await;
            assert!(
                eventually(|| {
                    let last = |n: &ServerImpl| {
                        let part = n.raft_registry().get(p).expect("member");
                        let metrics = part.raft.metrics().borrow_watched().clone();
                        (
                            metrics.last_log_index,
                            metrics.last_applied.map(|l| l.index),
                        )
                    };
                    last(observer).1 == last(leader).0
                })
                .await,
                "the observer applies p{p}"
            );
        }
        set_promotion_root(&nodes[0], voter_root.path());
        set_promotion_root(observer, observer_root.path());
        lose_every_voter(nodes).await;
        let report = observer.promote_observer(1).await.expect("promoted");
        assert!(report.iter().all(|r| r.promoted && r.durable), "{report:?}");
        for p in 0..3u64 {
            create_obs_on(observer, p).await;
        }
        set_link(nodes, 0, OBSERVER, true).await;
        assert!(applies_every_log(&nodes[0], observer).await, "0 catches up");
        let promoted = registers_of(observer).into_iter().flatten().collect();
        Self {
            mode,
            reclaim_via_handoff: false,
            cluster,
            voter_root,
            observer_root,
            promoted,
        }
    }

    fn node(&self, n: u32) -> &ServerImpl {
        &self.cluster.nodes[n as usize]
    }

    fn observer(&self) -> &ServerImpl {
        self.node(OBSERVER)
    }

    /// Kills `n` and starts a new process over its data root, serving the same
    /// address. Only the link between voter 0 and the observer is up.
    async fn restart(&mut self, n: u32) {
        self.restart_after(n, || {}).await;
    }

    /// [`Self::restart`], running `on_disk` once the old process is gone.
    async fn restart_after(&mut self, n: u32, on_disk: impl FnOnce()) {
        self.restart_linked(n, true, on_disk).await;
    }

    /// [`Self::restart_after`]. Unless `linked`, the new process boots cut off
    /// from the other node too.
    async fn restart_linked(&mut self, n: u32, linked: bool, on_disk: impl FnOnce()) {
        let root = match n {
            0 => self.voter_root.path(),
            _ => self.observer_root.path(),
        };
        let other = if n == 0 { OBSERVER } else { 0 };
        set_link(&self.cluster.nodes, n, other, false).await;
        let old = &self.cluster.nodes[n as usize];
        crash_members(old).await;
        self.cluster.handles[n as usize].abort();
        let mut node = restart_process(old);
        node.replication_mode = self.mode;
        node.reclaim_via_handoff = self.reclaim_via_handoff;
        set_promotion_root(&node, root);
        for peer in (0..=OBSERVER).filter(|peer| *peer != n && !(linked && *peer == other)) {
            node.peers.fail_node(peer).await;
        }
        let accepted = &self.cluster.accepted[n as usize];
        assert!(
            eventually(|| accepted.open() == 0).await,
            "the crashed process {n} serves nobody"
        );
        on_disk();
        let listener = same_socket(&self.cluster.listeners[n as usize]);
        let (handle, accepted) = serve_peer_facing(&node, listener);
        self.cluster.handles[n as usize] = handle;
        self.cluster.accepted[n as usize] = accepted;
        if linked {
            self.node(other).peers.heal_node(n).await;
        }
        tokio::time::timeout(std::time::Duration::from_secs(90), node.raft_bootstrap())
            .await
            .expect("the restarted node boots");
        self.cluster.nodes[n as usize] = node;
    }

    /// Voter 0 leads every partition as its sole voter, holds `jobs`
    /// acknowledged instances of each and takes one more.
    async fn voter_0_serves(&self, jobs: usize, when: &str) {
        let voter = self.node(0);
        for p in 0..3u64 {
            assert!(
                eventually(|| voter.i_lead_raft(p)).await,
                "{when}: voter 0 leads p{p}"
            );
            assert_eq!(voters_of(voter, p), vec![0], "{when}: p{p}");
            let part = voter.raft_registry().get(p).expect("member");
            // The tick that finishes a hand-back whose completion was lost. One
            // that runs before the vote's move commits leaves the proposals
            // held for the next, as in production.
            for _ in 0..200 {
                voter.settle_moved_vote(p).await;
                if !part.proposals_held() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            assert!(!part.proposals_held(), "{when}: p{p} takes no writes");
            await_own_log_applied(&part, p).await;
            assert_eq!(obs_jobs(voter, p).await, jobs, "{when}: p{p} lost writes");
            create_obs_instance(&part, p).await;
            assert_eq!(obs_jobs(voter, p).await, jobs + 1, "{when}: p{p}");
        }
    }

    /// The observer neither votes nor leads, and keeps no promotion marker.
    fn observer_stands_down(&self, when: &str) {
        let observer = self.observer();
        let marker = crate::promoted_lineage::read_marker(self.observer_root.path());
        assert_eq!(marker, Ok(None), "{when}");
        for p in 0..3u64 {
            assert!(!observer.i_lead_raft(p), "{when}: leads p{p}");
            assert!(
                !voters_of(observer, p).contains(&u64::from(OBSERVER)),
                "{when}: votes in p{p}"
            );
        }
    }

    /// The observer leads every partition as its sole voter; voter 0 leads none.
    async fn observer_serves(&self, when: &str) {
        let observer = self.observer();
        for p in 0..3u64 {
            assert!(
                eventually(|| observer.i_lead_raft(p)).await,
                "{when}: the observer leads p{p}"
            );
            assert_eq!(voters_of(observer, p), vec![u64::from(OBSERVER)], "{when}");
            assert!(!self.node(0).i_lead_raft(p), "{when}: voter 0 leads p{p}");
        }
    }

    /// Makes voter 0 reserve the hand-off of `p` and catch up. The vote stays.
    async fn prepare(&self, p: u64) {
        let observer = self.observer();
        let epoch = self.promoted[p as usize].0;
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.lease_operator_hand_back(p));
        assert!(observer.ensure_promotion_seed_snapshot(&part, p).await);
        observer.reply_handoff_ack(0, p, epoch, true).await;
        let reserved = observer.await_handoff_reservation(p, 0, epoch).await;
        assert_eq!(reserved, Ok(epoch + 1), "p{p}");
        assert_eq!(observer.await_handoff_catchup(&part, p, 0).await, Ok(()));
        observer.release_handoff_lease(p);
    }

    /// The hand-back a crash cut short finishes, from the periodic ticks and,
    /// if `retry`, the operator's command. Voter 0 then survives a restart.
    async fn finishes(&mut self, retry: bool, when: &str) {
        let done = |t: &Self| {
            (0..3u64).all(|p| t.node(0).i_lead_raft(p) && voters_of(t.node(0), p) == vec![0])
        };
        for _ in 0..200 {
            if done(self) {
                break;
            }
            for p in 0..3u64 {
                self.node(0).settle_moved_vote(p).await;
                self.observer().settle_moved_vote(p).await;
            }
            if retry {
                // Refused while nothing leads.
                self.observer().hand_back_observer_promotion().await.ok();
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(done(self), "{when}: the hand-back finishes");
        self.voter_0_serves(2, when).await;
        assert!(
            eventually(|| {
                (0..3).for_each(|p| self.observer().follow_moved_vote(p));
                crate::promoted_lineage::read_marker(self.observer_root.path()) == Ok(None)
            })
            .await,
            "{when}: the observer retires its marker"
        );
        self.observer_stands_down(when);
        self.restart(0).await;
        self.voter_0_serves(3, "after voter 0 restarted").await;
    }

    async fn stop(self) {
        shutdown_cluster(&self.cluster.nodes, self.cluster.handles).await;
    }
}

/// The voter that took the vote back restarts: it resumes as the sole voter
/// with every acknowledged write and takes new ones. The observer then
/// restarts as an observer. Red before the fix: the hand-back was refused, and
/// without the refusal voter 0 discarded its log at boot.
async fn a_durable_hand_back_survives_restarts(mode: ReplicationMode, replication_factor: u32) {
    let mut t = DurableHandBack::start_replicated(mode, replication_factor).await;
    // #4104: no automatic request moves a durable vote either.
    for p in 0..3u64 {
        t.observer()
            .handle_handoff_request(p, 0, "localhost:1".to_string())
            .await;
    }
    t.observer_serves("after an automatic request").await;
    // Voter 0 stops before it compacts past the hand-back. The observer comes
    // back empty and refuses the snapshot that names it sole voter, so only a
    // compaction after the restart lets it learn.
    t.node(0)
        .rebuild_depth_probe
        .hold_hand_back_compaction
        .store(true, std::sync::atomic::Ordering::SeqCst);
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.voter_0_serves(2, "after the hand-back").await;
    t.observer_stands_down("after the hand-back");
    assert!(
        crate::adopted_lineage::read_record(t.voter_root.path())
            .expect("readable")
            .is_none_or(|r| r.partitions.is_empty()),
        "voter 0 retired its adoptions"
    );
    t.restart(0).await;
    t.voter_0_serves(3, "after voter 0 restarted").await;
    t.restart(OBSERVER).await;
    t.observer_stands_down("after the observer restarted");
    let moved: Vec<_> = t.promoted.iter().map(|(e, _)| Some((e + 1, 0))).collect();
    assert!(
        eventually(|| registers_of(t.observer()) == moved).await,
        "it follows voter 0 again: {:?}",
        registers_of(t.observer())
    );
    t.voter_0_serves(4, "after the observer restarted").await;
    assert!(
        applies_every_log(t.observer(), t.node(0)).await,
        "the observer learns from voter 0 again"
    );
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_hand_back_survives_restarts_quorum() {
    a_durable_hand_back_survives_restarts(ReplicationMode::Quorum, 3).await;
}

/// With one configured voter the handed-back group has the same voters as the
/// configured one. Red before the fix: voter 0 took its log for an ordinary
/// group's and restarted without the acknowledged writes and its epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_hand_back_survives_restarts_rf1_quorum() {
    a_durable_hand_back_survives_restarts(ReplicationMode::Quorum, 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_hand_back_survives_restarts_rf1_leader_durable() {
    a_durable_hand_back_survives_restarts(ReplicationMode::LeaderDurable, 1).await;
}

/// The observer restarts first, while voter 0 has not compacted past the
/// hand-back. It can only learn once voter 0 restarted and resumed the lineage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_restart_before_the_voters_rf1_quorum() {
    let mut t = DurableHandBack::start_replicated(ReplicationMode::Quorum, 1).await;
    t.node(0)
        .rebuild_depth_probe
        .hold_hand_back_compaction
        .store(true, std::sync::atomic::Ordering::SeqCst);
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.voter_0_serves(2, "after the hand-back").await;
    t.restart(OBSERVER).await;
    t.observer_stands_down("after the observer restarted");
    t.voter_0_serves(3, "after the observer restarted").await;
    t.restart(0).await;
    let moved: Vec<_> = t.promoted.iter().map(|(e, _)| Some((e + 1, 0))).collect();
    assert_eq!(registers_of(t.node(0)), moved, "its epochs are restored");
    t.voter_0_serves(4, "after voter 0 restarted").await;
    assert!(
        applies_every_log(t.observer(), t.node(0)).await,
        "the observer learns from voter 0 again"
    );
    t.observer_stands_down("after both restarted");
    t.stop().await;
}

/// The same single-voter log without the stamp of a hand-back is an ordinary
/// group: boot leaves it to the usual path, without a register or a fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ordinary_single_voter_log_is_not_resumed_as_handed_back() {
    let t = DurableHandBack::start_replicated(ReplicationMode::Quorum, 1).await;
    hand_back_to_voter_0(&t.cluster.nodes).await;
    let voter = t.node(0);
    let dir = voter.raft_member_dir(0).expect("a data directory");
    crash_members(voter).await;
    assert_eq!(crate::raft::durable_voters(&dir).expect("readable"), [0]);
    crate::self_promotion::unstamp(&dir).expect("unstamped");
    let node = restart_process(voter);
    set_promotion_root(&node, t.voter_root.path());
    let engine = node.engine.local_for_partition(0).expect("owned").clone();
    let transport = node.raft_transport();
    assert!(
        !node
            .host_handed_back_partition(0, &engine, &transport)
            .await
    );
    assert!(node.raft_registry().get(0).is_none(), "left to the caller");
    assert_eq!(registers_of(&node)[0], None);
    t.stop().await;
}

/// A hand-off installs its receiver while boot is about to host the partition.
/// Boot waits for it and never reads the log, where an append in progress looks
/// like a broken record. Red before the fix: boot read the log first and
/// refused to start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn boot_does_not_read_the_log_of_an_installed_member_quorum() {
    use std::io::Write;
    let t = DurableHandBack::start(ReplicationMode::Quorum).await;
    t.node(0)
        .rebuild_depth_probe
        .hold_hand_back_compaction
        .store(true, std::sync::atomic::Ordering::SeqCst);
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.voter_0_serves(2, "after the hand-back").await;
    let voter = t.node(0);
    let engine = voter.engine.local_for_partition(0).expect("owned").clone();
    let transport = voter.raft_transport();
    let dir = voter.raft_member_dir(0).expect("a data directory");
    // The state in the middle of the installation: the lock is held, no member
    // is registered, and the newest segment ends in half a record.
    let guard = voter.partition_rebuild_lock(0).lock_owned().await;
    let part = voter.raft_registry().remove_for_test(0).expect("member");
    let segment = std::fs::read_dir(&dir)
        .expect("readable")
        .map(|e| e.expect("entry").path())
        .filter(|f| f.extension().is_some_and(|e| e == "ndjson"))
        .max()
        .expect("a segment");
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&segment)
        .expect("open");
    let whole = file.metadata().expect("metadata").len();
    file.write_all(b"{\"half\":").expect("append");
    assert!(crate::raft::durable_voters(&dir).is_err(), "half a record");

    let mut boot = Box::pin(voter.host_handed_back_partition(0, &engine, &transport));
    let early = tokio::time::timeout(std::time::Duration::from_millis(200), &mut boot).await;
    assert!(early.is_err(), "boot waits for the installation");
    voter.raft_registry().insert(part.clone());
    drop(guard);
    assert!(boot.await, "the partition is hosted");
    let hosted = voter.raft_registry().get(0).expect("member");
    assert!(std::sync::Arc::ptr_eq(&hosted, &part), "the same member");
    file.set_len(whole).expect("restored");
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_hand_back_survives_restarts_leader_durable() {
    a_durable_hand_back_survives_restarts(ReplicationMode::LeaderDurable, 3).await;
}

/// With `NANOBPMN_RECLAIM_HANDOFF=1` boot defers hosting what this node owns,
/// but not a vote that was handed back: the owner restores its epoch, so a
/// replica still pinned to the old observer rejoins it. Red before the fix: the
/// deferral came first, and the owner restarted without an epoch or a fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_back_owner_restarts_fenced_with_reclaim_via_handoff_quorum() {
    let mut t = DurableHandBack::start(ReplicationMode::Quorum).await;
    t.reclaim_via_handoff = true;
    assert_eq!(t.node(0).engine.topology().owner_of(0), 0, "0 owns p0");
    // Voter 1 follows the promoted observer and misses the hand-back.
    set_link(&t.cluster.nodes, 1, OBSERVER, true).await;
    assert!(applies_every_log(t.node(1), t.observer()).await);
    set_link(&t.cluster.nodes, 1, OBSERVER, false).await;
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.voter_0_serves(2, "after the hand-back").await;
    assert!(
        crate::adopted_lineage::read_record(t.voter_root.path())
            .expect("readable")
            .is_none_or(|r| r.partitions.is_empty()),
        "voter 0 retired its adoptions"
    );

    t.restart(0).await;
    let moved: Vec<_> = t.promoted.iter().map(|(e, _)| Some((e + 1, 0))).collect();
    assert_eq!(registers_of(t.node(0)), moved, "its epochs are restored");
    t.voter_0_serves(3, "after voter 0 restarted").await;

    let pinned: Vec<_> = t.promoted.iter().copied().map(Some).collect();
    assert_eq!(registers_of(t.node(1)), pinned, "voter 1 missed it all");
    set_link(&t.cluster.nodes, 0, 1, true).await;
    assert!(
        eventually(|| registers_of(t.node(1)) == moved).await,
        "voter 1 follows voter 0: {:?}",
        registers_of(t.node(1))
    );
    assert!(
        applies_every_log(t.node(1), t.node(0)).await,
        "voter 1 rejoins"
    );
    for p in 0..3u64 {
        assert!(t.node(0).i_lead_raft(p), "voter 0 still leads p{p}");
        assert_replica_state_matches(t.node(0), t.node(1), p).await;
    }
    t.stop().await;
}

/// Both nodes crash after voter 0 durably reserved the hand-off and before the
/// vote moves. The observer still holds the only vote, voter 0 comes back as its
/// receiver, and a retried hand-back finishes.
async fn a_voter_crash_before_the_vote_moves_loses_nothing(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
    for (p, &(epoch, _)) in (0u64..).zip(&t.promoted) {
        let observer = t.observer();
        assert!(observer.lease_operator_hand_back(p));
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.ensure_promotion_seed_snapshot(&part, p).await);
        observer.reply_handoff_ack(0, p, epoch, true).await;
        let reserved = observer.await_handoff_reservation(p, 0, epoch).await;
        assert_eq!(reserved, Ok(epoch + 1), "p{p}");
        // One partition may crash with an empty log. The others hold a copy,
        // which the self-promotion gate must resume although voters 1 and 2 are
        // down.
        if p != 2 {
            assert_eq!(observer.await_handoff_catchup(&part, p, 0).await, Ok(()));
        }
        observer.release_handoff_lease(p);
    }
    // The observer crashes at the same step: it resumes its marked lineage.
    t.restart(OBSERVER).await;
    t.observer_serves("after the observer's crash").await;
    t.restart(0).await;
    t.observer_serves("after both crashed").await;
    assert!(
        applies_every_log(t.node(0), t.observer()).await,
        "voter 0 catches up again"
    );
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.voter_0_serves(2, "after the retry").await;
    t.observer_stands_down("after the retry");
    t.restart(0).await;
    t.voter_0_serves(3, "after voter 0 restarted").await;
    t.stop().await;
}

/// The final membership commits, then both nodes crash: voter 0 before it
/// hears of the completion, the observer before it retires its marker. Voter 0
/// resumes as the sole voter; the observer retires the stale marker at boot
/// and never leads.
async fn a_crash_after_the_vote_moved_keeps_one_leader(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
    let observer = t.observer();
    let root = t.observer_root.path().to_path_buf();
    // What the observer has on disk until it retires its marker.
    let mut files = vec![
        crate::promoted_lineage::marker_path(&root),
        crate::adopted_lineage::record_path(&root),
    ];
    files.extend((0..3u64).filter_map(|p| observer.formed_epoch_marker(p)));
    let before: Vec<_> = files.iter().map(|f| std::fs::read(f).ok()).collect();
    for p in 0..3u64 {
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.lease_operator_hand_back(p));
        let epoch = observer
            .drive_durable_hand_back(p, &part, 0, std::time::Duration::from_secs(30))
            .await;
        assert_eq!(epoch, Ok(t.promoted[p as usize].0 + 1), "p{p}");
        observer.release_handoff_lease(p);
    }
    t.restart(0).await;
    t.voter_0_serves(2, "after voter 0 restarted").await;
    t.restart_after(OBSERVER, || {
        for (file, content) in files.iter().zip(before) {
            match content {
                Some(c) => std::fs::write(file, c).expect("restore"),
                None => drop(std::fs::remove_file(file)),
            }
        }
    })
    .await;
    assert!(
        eventually(|| t.observer().observer_promotion_root().is_some_and(|r| {
            (0..3).for_each(|p| t.observer().follow_moved_vote(p));
            crate::promoted_lineage::read_marker(&r) == Ok(None)
        }))
        .await,
        "the observer retires its stale marker"
    );
    t.observer_stands_down("after the observer restarted");
    t.voter_0_serves(3, "with the observer back").await;
    assert!(
        applies_every_log(t.observer(), t.node(0)).await,
        "the observer learns from voter 0"
    );
    t.stop().await;
}

/// Voter 0 crashes after it reserved the hand-off, so it reserves the next
/// epoch for the retry. The vote moves and the completion is lost. An
/// announcement the reserved epoch beats must not replace the lineage, whether
/// it arrives before or after the tick that retires the adoption. Red before
/// the fix in `quorum` mode: the register named the epoch below.
async fn a_lost_completion_after_a_second_reservation_keeps_the_lineage(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
    for p in 0..3u64 {
        t.prepare(p).await;
    }
    t.restart(0).await;
    t.observer_serves("after voter 0 crashed").await;
    for (p, &(epoch, _)) in (0u64..).zip(&t.promoted) {
        let (voter, observer) = (t.node(0), t.observer());
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.lease_operator_hand_back(p));
        let reserved = observer
            .drive_durable_hand_back(p, &part, 0, std::time::Duration::from_secs(30))
            .await;
        observer.release_handoff_lease(p);
        assert_eq!(reserved, Ok(epoch + 2), "p{p} is reserved above the first");

        let member = voter.raft_registry().get(p).expect("member");
        assert!(
            eventually(|| {
                let applied = member.applied_membership();
                applied.membership().voter_ids().eq([0])
            })
            .await,
            "voter 0 applies the final membership of p{p}"
        );
        let retired = || {
            let record = crate::adopted_lineage::read_record(t.voter_root.path());
            record.expect("readable").and_then(|r| r.of(p)).is_none()
        };
        // The completion is never sent. p0 meets the announcement without a
        // tick; an RPC of the observer may retire its adoption at any time.
        if p != 0 {
            voter.settle_moved_vote(p).await;
            assert!(retired(), "p{p}: the tick retires the adoption");
        }
        assert!(
            !voter.handle_promotion(p, epoch + 2, 1).await,
            "p{p}: the reserved epoch beats voter 1's announcement"
        );
        assert_eq!(voter.promotion_register(p), Some((epoch + 2, 0)), "p{p}");
        let same = voter.raft_registry().get(p).expect("member");
        assert!(Arc::ptr_eq(&member, &same), "p{p} keeps its member");
    }
    t.voter_0_serves(2, "after the announcements").await;
    t.restart(0).await;
    t.voter_0_serves(3, "after voter 0 restarted").await;
    t.stop().await;
}

/// The vote of p0 moves, but the observer cannot make its marker's retirement
/// durable. It keeps the promotion, so the operator's retry finishes the
/// retirement and hands back the rest.
async fn a_retry_finishes_a_failed_marker_retirement(mode: ReplicationMode) {
    use crate::promoted_lineage::faults;
    let mut t = DurableHandBack::start(mode).await;
    let observer = t.observer();
    let marker = crate::promoted_lineage::marker_path(t.observer_root.path());
    faults::arm(&marker, faults::Op::SyncAfterRename);
    let part = observer.raft_registry().get(0).expect("member");
    assert!(observer.lease_operator_hand_back(0));
    let epoch = observer
        .drive_durable_hand_back(0, &part, 0, std::time::Duration::from_secs(30))
        .await;
    assert_eq!(epoch, Ok(t.promoted[0].0 + 1));
    observer.release_handoff_lease(0);
    let voting =
        || crate::promoted_lineage_server::voting_role_evidence(&part, u64::from(OBSERVER));
    for _ in 0..200 {
        if voting().await == Some(false) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(voting().await, Some(false), "the vote of p0 moved");
    observer.follow_moved_vote(0);
    assert_eq!(
        observer.promotion_register(0),
        Some(t.promoted[0]),
        "an uncertain retirement is not taken for a finished one"
    );
    // Red before the fix: a crash here left neither a marker nor a record.
    let record = crate::adopted_lineage::read_record(t.observer_root.path());
    let followed = record.expect("readable").and_then(|r| r.of(0));
    assert_eq!(
        followed.map(|e| (e.epoch, e.leader)),
        Some((t.promoted[0].0 + 1, 0)),
        "whom the observer follows is durable before its marker goes"
    );
    faults::clear(&marker);
    let mut retried = Err(crate::observer_hand_back::ObserverHandBackError::InProgress);
    for _ in 0..200 {
        retried = observer.hand_back_observer_promotion().await;
        // The voter's matched index in the observer's view may trail.
        if !matches!(
            retried,
            Err(crate::observer_hand_back::ObserverHandBackError::NoCaughtUpVoter { .. })
        ) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let handed: Vec<u64> = retried
        .expect("the retry succeeds")
        .iter()
        .map(|h| h.partition)
        .collect();
    assert_eq!(handed, vec![1, 2], "the retry hands back only the rest");
    t.observer_stands_down("after the retry");
    t.restart(OBSERVER).await;
    t.observer_stands_down("after the observer restarted");
    t.voter_0_serves(2, "after the retry").await;
    t.stop().await;
}

/// The votes of all partitions moved, but the last marker retirement failed. A
/// retry succeeds with nothing left to move, whether it or a reconciliation
/// tick finishes the retirement. Red before the fix: it answered 409 and kept
/// the completed promotion.
async fn a_retry_with_only_a_retirement_left_succeeds(mode: ReplicationMode) {
    for tick_first in [false, true] {
        retry_the_last_retirement(mode, tick_first).await;
    }
}

async fn retry_the_last_retirement(mode: ReplicationMode, tick_first: bool) {
    use crate::observer_hand_back::ObserverHandBackError::NotPromoted;
    use crate::promoted_lineage::faults;
    let t = DurableHandBack::start(mode).await;
    let observer = t.observer();
    let marker = crate::promoted_lineage::marker_path(t.observer_root.path());
    let moved = |p: u64| Some((t.promoted[p as usize].0 + 1, 0));
    for p in 0..3u64 {
        if p == 2 {
            // The last partition: its retirement removes the marker file.
            faults::arm(&marker, faults::Op::Remove);
        }
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.lease_operator_hand_back(p));
        observer
            .drive_durable_hand_back(p, &part, 0, std::time::Duration::from_secs(30))
            .await
            .expect("the vote moves");
        observer.release_handoff_lease(p);
        let applied = || part.applied_membership().membership().voter_ids().eq([0]);
        assert!(eventually(applied).await, "p{p}: applied");
        observer.follow_moved_vote(p);
        let kept = Some(t.promoted[p as usize]);
        let expected = if p == 2 { kept } else { moved(p) };
        assert_eq!(observer.promotion_register(p), expected, "p{p}");
    }
    faults::clear(&marker);
    if tick_first {
        observer.follow_moved_vote(2);
        assert_eq!(observer.promotion_register(2), moved(2));
    }
    let retried = observer.hand_back_observer_promotion().await;
    assert_eq!(retried, Ok(Vec::new()), "tick first: {tick_first}");
    assert_eq!(observer.promotion_register(2), moved(2));
    assert!(
        observer.observer_promotion.lock().await.is_none(),
        "the completed promotion is dropped"
    );
    t.observer_stands_down("after the retry");
    let repeated = observer.hand_back_observer_promotion().await;
    assert_eq!(repeated, Err(NotPromoted), "nothing is left to finish");
    t.stop().await;
}

/// Voter 0 restarted after its first reservation, so it holds the handed-back
/// lineage above the epoch the observer derives. The last marker retirement
/// failed, a tick finished it, and voter 0's announcement moved the register
/// on. Red before the fix (#5244): the retry answered 409 and kept the
/// completed promotion.
async fn a_retry_after_a_second_reservation_succeeds(mode: ReplicationMode) {
    use crate::observer_hand_back::ObserverHandBackError::NotPromoted;
    use crate::promoted_lineage::faults;
    let mut t = DurableHandBack::start(mode).await;
    for p in 0..3u64 {
        t.prepare(p).await;
    }
    t.restart(0).await;
    t.observer_serves("after voter 0 crashed").await;
    let observer = t.observer();
    let marker = crate::promoted_lineage::marker_path(t.observer_root.path());
    for (p, &(epoch, _)) in (0u64..).zip(&t.promoted) {
        if p == 2 {
            // The last partition: its retirement removes the marker file.
            faults::arm(&marker, faults::Op::Remove);
        }
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.lease_operator_hand_back(p));
        let reserved = observer
            .drive_durable_hand_back(p, &part, 0, std::time::Duration::from_secs(30))
            .await;
        observer.release_handoff_lease(p);
        assert_eq!(reserved, Ok(epoch + 2), "p{p} is reserved above the first");
        let applied = || part.applied_membership().membership().voter_ids().eq([0]);
        assert!(eventually(applied).await, "p{p}: applied");
        observer.follow_moved_vote(p);
    }
    assert_eq!(
        observer.promotion_register(2),
        Some(t.promoted[2]),
        "the last retirement failed"
    );
    faults::clear(&marker);
    observer.follow_moved_vote(2);
    for (p, &(epoch, _)) in (0u64..).zip(&t.promoted) {
        t.node(0).settle_moved_vote(p).await;
        assert!(
            observer.handle_promotion(p, epoch + 2, 0).await,
            "the observer follows voter 0's announcement of p{p}"
        );
        assert_eq!(observer.promotion_register(p), Some((epoch + 2, 0)));
    }
    let retried = observer.hand_back_observer_promotion().await;
    assert_eq!(retried, Ok(Vec::new()));
    assert!(
        observer.observer_promotion.lock().await.is_none(),
        "the completed promotion is dropped"
    );
    t.observer_stands_down("after the retry");
    let repeated = observer.hand_back_observer_promotion().await;
    assert_eq!(repeated, Err(NotPromoted), "nothing is left to finish");
    t.voter_0_serves(2, "after the retry").await;
    t.stop().await;
}

/// The vote of every partition moved to voter 0 and a tick finished the last
/// retirement. Voter 0 then passed the inherited log on to voter 1, whose
/// announcement reaches the observer: the lineage descends from the hand-back
/// at a later epoch under another leader, so the retry still succeeds (#5244).
async fn a_retry_after_an_onward_hand_off_succeeds(mode: ReplicationMode) {
    use crate::observer_hand_back::ObserverHandBackError::NotPromoted;
    let t = DurableHandBack::start(mode).await;
    for p in 0..3u64 {
        t.prepare(p).await;
    }
    let observer = t.observer();
    for (p, &(epoch, _)) in (0u64..).zip(&t.promoted) {
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.lease_operator_hand_back(p));
        let reserved = observer
            .drive_durable_hand_back(p, &part, 0, std::time::Duration::from_secs(30))
            .await;
        observer.release_handoff_lease(p);
        assert_eq!(reserved, Ok(epoch + 1), "p{p}");
        let applied = || part.applied_membership().membership().voter_ids().eq([0]);
        assert!(eventually(applied).await, "p{p}: applied");
        observer.follow_moved_vote(p);
        assert!(observer.handle_promotion(p, epoch + 2, 1).await, "p{p}");
        assert_eq!(observer.promotion_register(p), Some((epoch + 2, 1)));
    }
    let retried = observer.hand_back_observer_promotion().await;
    assert_eq!(retried, Ok(Vec::new()));
    assert!(observer.observer_promotion.lock().await.is_none());
    let repeated = observer.hand_back_observer_promotion().await;
    assert_eq!(repeated, Err(NotPromoted), "nothing is left to finish");
    t.stop().await;
}

/// The register and the proof that its vote moved are one snapshot, for the
/// tick that publishes them and for the retry that reads them: no announcement
/// gets in between and leaves the retry with a later register and no proof.
/// Each side is stopped at the proof by holding its lock; the register must
/// then be locked too. Red before the fix, on either side (#5244).
async fn a_moved_register_is_never_seen_without_its_proof(mode: ReplicationMode) {
    use std::time::{Duration, Instant};

    use crate::promoted_lineage::faults;
    let t = DurableHandBack::start(mode).await;
    for p in 0..3u64 {
        t.prepare(p).await;
    }
    let observer = t.observer();
    let marker = crate::promoted_lineage::marker_path(t.observer_root.path());
    for (p, &(epoch, _)) in (0u64..).zip(&t.promoted) {
        if p == 2 {
            // Nothing follows the last vote until its proof's lock is held.
            faults::arm(&marker, faults::Op::Remove);
        }
        let part = observer.raft_registry().get(p).expect("member");
        assert!(observer.lease_operator_hand_back(p));
        let reserved = observer
            .drive_durable_hand_back(p, &part, 0, Duration::from_secs(30))
            .await;
        observer.release_handoff_lease(p);
        assert_eq!(reserved, Ok(epoch + 1), "p{p}");
        let applied = || part.applied_membership().membership().voter_ids().eq([0]);
        assert!(eventually(applied).await, "p{p}: applied");
        observer.follow_moved_vote(p);
    }
    // Whether the register stays locked for a second within the next 30. No
    // `await` here: the caller holds the proof's lock.
    let register_stays_locked = || {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut locked_since = None;
        while Instant::now() < deadline {
            if observer.promotion_epoch.try_lock().is_ok() {
                locked_since = None;
            } else if locked_since.get_or_insert_with(Instant::now).elapsed()
                > Duration::from_secs(1)
            {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        false
    };

    let (tick, atomic) = {
        let _proof = observer.lineage.moved_votes.lock().expect("proof");
        faults::clear(&marker);
        let node = observer.clone();
        let tick = tokio::task::spawn_blocking(move || node.follow_moved_vote(2));
        (tick, register_stays_locked())
    };
    tick.await.expect("tick");
    assert!(atomic, "the tick published the register before its proof");
    let (epoch, _) = t.promoted[2];
    assert_eq!(observer.promotion_register(2), Some((epoch + 1, 0)));

    let (retry, atomic) = {
        let _proof = observer.lineage.moved_votes.lock().expect("proof");
        let node = observer.clone();
        let retry = tokio::spawn(async move { node.hand_back_observer_promotion().await });
        (retry, register_stays_locked())
    };
    assert_eq!(retry.await.expect("retry"), Ok(Vec::new()));
    assert!(atomic, "the register could move on while the retry read");
    t.stop().await;
}

/// Voter 0 promotes itself with a fresh log over the observer, at the epoch a
/// second reservation would also get. No vote was handed back, so the command
/// does not report a completed hand-back (#5244).
async fn a_fresh_lineage_is_not_a_finished_hand_back(mode: ReplicationMode) {
    use crate::observer_hand_back::ObserverHandBackError::NotPromoted;
    let t = DurableHandBack::start(mode).await;
    let observer = t.observer();
    for (p, &(epoch, leader)) in (0u64..).zip(&t.promoted) {
        let fresh = t.node(0).self_promotion_claim((epoch, leader));
        assert_eq!(fresh, epoch + 2, "the epoch alone does not tell them apart");
        assert!(observer.handle_promotion(p, fresh, 0).await, "p{p}");
    }
    let refused = observer.hand_back_observer_promotion().await;
    assert_eq!(refused, Err(NotPromoted));
    t.stop().await;
}

/// Voter 0's announcement reaches the observer while the observer still
/// applies the old membership, so it adopts voter 0's lineage instead of
/// following the vote. Whom it follows is durable before its marker goes, so a
/// restart still refuses the lost lineage. Red before the fix: nothing was
/// recorded.
async fn an_early_announcement_keeps_the_sender_fence(mode: ReplicationMode) {
    use crate::promoted_lineage::faults;
    let mut t = DurableHandBack::start(mode).await;
    let observer = t.observer();
    let root = t.observer_root.path().to_path_buf();
    let marked = || {
        let marker = crate::promoted_lineage::read_marker(&root).expect("readable");
        marker.and_then(|m| m.epoch_of(0))
    };
    let followed = || {
        let record = crate::adopted_lineage::read_record(&root).expect("readable");
        let entry = record.and_then(|r| r.of(0));
        entry.map(|e| (e.epoch, e.leader))
    };
    let (epoch, _) = t.promoted[0];
    let moved = Some((epoch + 1, 0));

    // The record cannot be written: the marker stays.
    let record = crate::adopted_lineage::record_path(&root);
    faults::arm(&record, faults::Op::SyncFile);
    assert!(!observer.handle_promotion(0, epoch + 1, 0).await);
    assert_eq!((marked(), followed()), (Some(epoch), None));
    faults::clear(&record);

    // The marker cannot be rewritten: the record is there already.
    let marker = crate::promoted_lineage::marker_path(&root);
    faults::arm(&marker, faults::Op::SyncFile);
    assert!(!observer.handle_promotion(0, epoch + 1, 0).await);
    assert_eq!((marked(), followed()), (Some(epoch), moved));
    faults::clear(&marker);

    assert!(
        observer.handle_promotion(0, epoch + 1, 0).await,
        "acknowledged"
    );
    assert_eq!((marked(), followed()), (None, moved));

    t.restart(OBSERVER).await;
    let observer = t.observer();
    assert_eq!(observer.receiver_adopted_for(0), moved, "fenced again");
    let part = observer.raft_registry().get(0).expect("member");
    for stale in [1, 2] {
        let answer = observer
            .refuse_unadopted_raft_sender(0, &part, &vote_from(stale, 1_000))
            .await;
        assert!(answer.is_err(), "voter {stale} of the lost lineage");
    }
    t.stop().await;
}

/// The observer crashes with only the joint membership in its log, because
/// voter 0 became unreachable. Neither side can lead alone; once both are up
/// the hand-back finishes, by itself or with a retry.
async fn a_crash_in_the_joint_membership_is_finished(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
    for p in 0..3u64 {
        t.prepare(p).await;
    }
    set_link(&t.cluster.nodes, 0, OBSERVER, false).await;
    for p in 0..3u64 {
        let part = t.observer().raft_registry().get(p).expect("member");
        let change = part.change_voters_to(vec![0]);
        let change = tokio::time::timeout(std::time::Duration::from_secs(2), change).await;
        assert!(change.is_err(), "p{p} cannot commit without voter 0");
        assert!(part.in_joint_config(), "p{p}");
    }
    t.restart(OBSERVER).await;
    t.finishes(true, "after the joint membership").await;
    t.stop().await;
}

/// Only voter 0 crashes in the joint membership: its log holds the joint entry,
/// nobody's the final one, and the observer keeps running. Voter 0 resumes that
/// log. It boots cut off from the observer, so nothing can refill it, and it
/// neither leads nor takes a write alone. Once they are linked again the
/// hand-back finishes.
async fn a_voter_crash_in_the_joint_membership_is_finished(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
    for p in 0..3u64 {
        t.prepare(p).await;
    }
    assert!(
        applies_every_log(t.node(0), t.observer()).await,
        "voter 0 holds the whole log"
    );
    set_link(&t.cluster.nodes, 0, OBSERVER, false).await;
    let both = vec![0, u64::from(OBSERVER)];
    let mut joint_ids = Vec::new();
    let mut dirs = Vec::new();
    for p in 0..3u64 {
        let part = t.observer().raft_registry().get(p).expect("member");
        let change = part.change_voters_to(vec![0]);
        let change = tokio::time::timeout(std::time::Duration::from_secs(2), change).await;
        assert!(change.is_err(), "p{p} cannot commit without voter 0");
        // Voter 0 takes the observer's own joint entry; its answer is lost.
        let metrics = part.raft.metrics().borrow_watched().clone();
        let joint = metrics.membership_config;
        let log_id = joint.log_id().expect("a logged membership");
        assert_eq!(joint.membership().get_joint_config().len(), 2, "p{p}");
        assert_eq!(metrics.last_log_index, Some(log_id.index), "p{p}: the last");
        assert!(metrics.last_applied < Some(log_id), "p{p}: uncommitted");
        let entry = crate::oraft::Entry {
            log_id,
            payload: crate::oraft::EntryPayload::Membership(joint.membership().clone()),
        };
        append_as(t.node(0), p, &part, vec![entry], None).await;
        joint_ids.push(log_id);
        dirs.push(t.node(0).raft_member_dir(p).expect("a data directory"));
    }
    t.restart_linked(0, false, || {
        for dir in &dirs {
            let voters = crate::raft::durable_voters(dir).expect("a readable log");
            assert_eq!(voters, both, "{dir:?} holds the joint membership");
        }
    })
    .await;

    let voter = t.node(0);
    let mut terms = Vec::new();
    for (p, log_id) in (0u64..).zip(&joint_ids) {
        let part = voter.raft_registry().get(p).expect("member");
        assert!(part.has_durable_log(), "p{p} is on disk");
        assert_eq!(part.effective_voter_ids().await.expect("runs"), both);
        let held = part
            .raft
            .with_raft_state(|s| *s.membership_state.effective().log_id());
        assert_eq!(held.await.expect("runs"), Some(*log_id), "p{p} is resumed");
        assert!(voter.is_adopted_receiver(p), "p{p} follows the observer");
        terms.push(part.raft.metrics().borrow_watched().current_term);
    }
    // It campaigns, so it would lead if its own vote were enough. A pre-vote
    // does not raise the term, so ask for the election itself.
    campaign_all(voter).await;
    assert!(
        eventually(|| {
            (0u64..).zip(&terms).all(|(p, term)| {
                assert!(!voter.i_lead_raft(p), "voter 0 leads p{p} alone");
                let part = voter.raft_registry().get(p).expect("member");
                part.raft.metrics().borrow_watched().current_term > *term
            })
        })
        .await,
        "voter 0 campaigns"
    );
    for p in 0..3u64 {
        voter.settle_moved_vote(p).await;
        let part = voter.raft_registry().get(p).expect("member");
        assert!(part.proposals_held(), "p{p} is held until the vote moves");
        let create = Command::create_instance_full("obs", Default::default(), Vec::new(), None);
        let write = part.propose_result(create, now_millis());
        let write = tokio::time::timeout(std::time::Duration::from_secs(5), write).await;
        assert!(write.expect("answers").is_err(), "p{p} took a write alone");
        assert!(!voter.i_lead_raft(p), "voter 0 leads p{p} alone");
        assert_eq!(voters_of(voter, p), both, "p{p}: the vote has not moved");
        assert_eq!(
            voters_of(t.observer(), p),
            both,
            "p{p}: nor for the observer"
        );
    }
    set_link(&t.cluster.nodes, 0, OBSERVER, true).await;
    t.finishes(true, "after voter 0 crashed in the joint membership")
        .await;
    t.stop().await;
}

/// Starts an election, without a pre-vote, in every partition of `node`.
async fn campaign_all(node: &ServerImpl) {
    for p in 0..3u64 {
        let part = node.raft_registry().get(p).expect("member");
        part.raft.trigger().elect(false).await.expect("runs");
    }
}

/// The observer crashes with the final membership in its log but not committed:
/// voter 0 holds only the joint one. Voter 0 cannot win against the longer log
/// and the observer no longer votes, so the observer must campaign to finish
/// the move. No operator command is needed.
async fn a_crash_before_the_final_membership_commits_is_finished(mode: ReplicationMode) {
    finishes_the_uncommitted_final_membership(mode, std::time::Duration::ZERO).await;
}

/// The same crash with a voter whose answers to vote requests arrive within the
/// RPC timeout (the shortest election timeout, 500 ms) but take longer than the
/// 100 ms between the observer's ticks. Red before the fix: each tick replaced
/// the candidate whose answer was on its way, so the hand-back never finished.
async fn slow_votes_still_finish_the_hand_back(mode: ReplicationMode) {
    let delay = std::time::Duration::from_millis(300);
    finishes_the_uncommitted_final_membership(mode, delay).await;
}

async fn finishes_the_uncommitted_final_membership(
    mode: ReplicationMode,
    vote_delay: std::time::Duration,
) {
    use openraft::storage::RaftLogStorageExt;
    let mut t = DurableHandBack::start(mode).await;
    for p in 0..3u64 {
        t.prepare(p).await;
    }
    assert!(
        applies_every_log(t.node(0), t.observer()).await,
        "voter 0 holds the whole log"
    );
    set_link(&t.cluster.nodes, 0, OBSERVER, false).await;
    let mut unfinished = Vec::new();
    let mut terms = Vec::new();
    for p in 0..3u64 {
        let observer = t.observer();
        let part = observer.raft_registry().get(p).expect("member");
        let metrics = part.raft.metrics().borrow_watched().clone();
        let last = metrics.last_applied.expect("applied");
        assert_eq!(metrics.last_log_index, Some(last.index), "p{p}");
        let members: std::collections::BTreeMap<u64, _> = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, n)| (*id, n.clone()))
            .collect();
        let entry = |index: u64, configs: &[u64]| crate::oraft::Entry {
            log_id: crate::oraft::LogId::new(*metrics.vote.leader_id(), index),
            payload: crate::oraft::EntryPayload::Membership(
                crate::oraft::Membership::new(
                    configs
                        .iter()
                        .map(|v| std::collections::BTreeSet::from([*v]))
                        .collect(),
                    members.clone(),
                )
                .expect("known voters"),
            ),
        };
        let joint = entry(last.index + 1, &[u64::from(OBSERVER), 0]);
        append_as(t.node(0), p, &part, vec![joint.clone()], None).await;
        terms.push(metrics.current_term);
        let dir = observer.raft_member_dir(p).expect("a data directory");
        unfinished.push((dir, vec![joint, entry(last.index + 2, &[0])]));
    }
    let delays = &t.node(0).rebuild_depth_probe.delay_vote_answers;
    *delays.lock().expect("delay") = vote_delay;
    // Voter 0 campaigns, so the observer cannot resume its old leadership. A
    // pre-vote would not raise the term, so ask for the election itself. Red
    // before the fix: openraft ignored the observer's election.
    campaign_all(t.node(0)).await;
    assert!(
        eventually(|| (0u64..).zip(&terms).all(|(p, term)| {
            let part = t.node(0).raft_registry().get(p).expect("member");
            part.raft.metrics().borrow_watched().current_term > *term
        }))
        .await,
        "voter 0 campaigns at a higher term"
    );
    t.restart_after(OBSERVER, || {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                for (dir, entries) in unfinished {
                    let mut log =
                        crate::raft_logstore::RaftLogStore::open(dir).expect("a readable log");
                    log.blocking_append(entries).await.expect("appended");
                }
            });
        });
    })
    .await;
    let election = t.observer().raft_registry().get(0).expect("member");
    let rpc_timeout = u128::from(election.raft.config().election_timeout_min);
    assert!(vote_delay.as_millis() < rpc_timeout, "answers in time");
    t.finishes(false, "after the uncommitted final membership")
        .await;
    t.stop().await;
}

/// The observer crashes after it recorded that it follows voter 0 and before
/// it retired its marker. Boot finishes the retirement and refuses every other
/// sender from the start.
async fn a_crash_before_the_marker_retires_is_finished(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
    let marker = crate::promoted_lineage::marker_path(t.observer_root.path());
    let before = std::fs::read(&marker).expect("a committed marker");
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.observer_stands_down("after the hand-back");
    t.restart_after(OBSERVER, || {
        std::fs::write(&marker, before).expect("the marker is back");
    })
    .await;
    t.observer_stands_down("after the observer restarted");
    for (p, (epoch, _)) in (0u64..).zip(&t.promoted) {
        let pin = t.observer().receiver_adopted_for(p);
        assert_eq!(pin, Some((epoch + 1, 0)), "p{p} is fenced");
    }
    t.voter_0_serves(2, "after the observer restarted").await;
    t.stop().await;
}

/// The observer crashes after it retired its marker and before it noted the new
/// epoch: only the record of whom it follows says that the vote moved.
async fn a_crash_before_the_new_epoch_is_noted_is_finished(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
    let formed: Vec<_> = (0..3u64)
        .map(|p| t.observer().formed_epoch_marker(p).expect("on disk"))
        .collect();
    let noted = || -> Vec<u64> {
        let read = |f| crate::restart_safe_formed_epoch(None, Some(f)).expect("readable");
        formed.iter().map(|f| read(f).expect("noted")).collect()
    };
    let old: Vec<u64> = t.promoted.iter().map(|(epoch, _)| *epoch).collect();
    let moved: Vec<_> = old.iter().map(|epoch| Some((epoch + 1, 0))).collect();
    assert_eq!(noted(), old);
    let before: Vec<_> = formed
        .iter()
        .map(|f| std::fs::read(f).expect("a formed epoch"))
        .collect();
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.observer_stands_down("after the hand-back");
    assert!(noted().iter().zip(&old).all(|(new, old)| *new == old + 1));
    let root = t.observer_root.path().to_path_buf();
    t.restart_after(OBSERVER, || {
        for (file, epoch) in formed.iter().zip(before) {
            std::fs::write(file, epoch).expect("the old epoch is back");
        }
        assert_eq!(noted(), old, "the new epoch is not noted");
        assert_eq!(crate::promoted_lineage::read_marker(&root), Ok(None));
        let record = crate::adopted_lineage::read_record(&root)
            .expect("readable")
            .expect("whom the observer follows is recorded");
        let followed = (0..3).map(|p| record.of(p).map(|e| (e.epoch, e.leader)));
        assert_eq!(followed.collect::<Vec<_>>(), moved);
    })
    .await;
    t.observer_stands_down("after the observer restarted");
    for (p, pin) in (0u64..).zip(&moved) {
        assert_eq!(t.observer().receiver_adopted_for(p), *pin, "p{p} is fenced");
    }
    assert!(
        eventually(|| registers_of(t.observer()) == moved).await,
        "it follows voter 0: {:?}",
        registers_of(t.observer())
    );
    t.voter_0_serves(2, "after the observer restarted").await;
    assert!(
        applies_every_log(t.observer(), t.node(0)).await,
        "the observer learns from voter 0"
    );
    t.observer_stands_down("after it caught up");
    t.stop().await;
}

/// Boot seeds the register from the marker while a tick follows the moved
/// vote. The tick waits for the marker lock, so it sees the seeded register and
/// retires the marker. Red before the fix: it looked at the register first and
/// went on without the marker.
async fn a_tick_during_boots_seeding_retires_the_marker(mode: ReplicationMode) {
    let t = DurableHandBack::start(mode).await;
    let observer = t.observer().clone();
    let part = observer.raft_registry().get(0).expect("member");
    assert!(observer.lease_operator_hand_back(0));
    observer
        .drive_durable_hand_back(0, &part, 0, std::time::Duration::from_secs(30))
        .await
        .expect("the vote moves");
    observer.release_handoff_lease(0);
    assert!(
        eventually(|| {
            let applied = part.applied_membership();
            applied.membership().voter_ids().eq([0])
        })
        .await,
        "the observer applies the final membership"
    );
    let register = |entry: Option<(u64, u64)>| {
        let mut map = observer.promotion_epoch.lock().expect("register");
        match entry {
            Some(entry) => map.insert(0, entry),
            None => map.remove(&0),
        }
    };
    tokio::task::block_in_place(|| {
        let booting = crate::promoted_lineage::marker_lock();
        register(None);
        let runtime = tokio::runtime::Handle::current();
        let ticking = observer.clone();
        let tick = std::thread::spawn(move || {
            let _runtime = runtime.enter();
            ticking.follow_moved_vote(0);
        });
        std::thread::sleep(std::time::Duration::from_millis(300));
        assert!(!tick.is_finished(), "the tick waits for boot's seeding");
        register(Some(t.promoted[0]));
        drop(booting);
        tick.join().expect("the tick ends");
    });
    assert_eq!(
        observer.promotion_register(0),
        Some((t.promoted[0].0 + 1, 0))
    );
    let marker = crate::promoted_lineage::read_marker(t.observer_root.path());
    let marker = marker.expect("readable").expect("p1 and p2 stay");
    assert_eq!(marker.epoch_of(0), None, "the marker of p0 is retired");
    t.stop().await;
}

/// Voter 0's core stops while it votes beside the observer. Recovery resumes
/// its durable log. Red before the fix: it came back as an empty voter on a
/// volatile log, and the vote could then move there.
async fn a_joint_voters_core_recovers_on_its_durable_log(mode: ReplicationMode) {
    let t = DurableHandBack::start(mode).await;
    t.prepare(0).await;
    assert!(applies_every_log(t.node(0), t.observer()).await);
    set_link(&t.cluster.nodes, 0, OBSERVER, false).await;
    let voter = t.node(0);
    let leader = t.observer().raft_registry().get(0).expect("member");
    let metrics = leader.raft.metrics().borrow_watched().clone();
    let last = metrics.last_applied.expect("applied");
    let members: std::collections::BTreeMap<u64, _> = metrics
        .membership_config
        .membership()
        .nodes()
        .map(|(id, n)| (*id, n.clone()))
        .collect();
    let log_id = crate::oraft::LogId::new(*metrics.vote.leader_id(), last.index + 1);
    let joint = crate::oraft::Entry {
        log_id,
        payload: crate::oraft::EntryPayload::Membership(
            crate::oraft::Membership::new(vec![[u64::from(OBSERVER)].into(), [0].into()], members)
                .expect("known voters"),
        ),
    };
    append_as(voter, 0, &leader, vec![joint], Some(log_id)).await;
    let old = voter.raft_registry().get(0).expect("member");
    assert!(
        eventually(|| old.raft.metrics().borrow_watched().last_applied == Some(log_id)).await,
        "voter 0 applies the joint membership"
    );
    if mode == ReplicationMode::Quorum {
        assert!(voter.fence_transferred_vote(0).await);
        let register = voter.promotion_register(0);
        assert_eq!(register, Some(t.promoted[0]), "the observer still votes");
    }
    old.raft.shutdown().await.expect("stopped");
    assert!(voter.recover_shutdown_partition(0).await, "recovered");
    let new = voter.raft_registry().get(0).expect("member");
    assert!(!Arc::ptr_eq(&old, &new), "a new core");
    assert!(new.has_durable_log(), "on the log voter 0 confirmed");
    // Asked of the core, which answers once it has started: its metrics name no
    // voter until it first publishes them.
    let voters = new
        .raft
        .with_raft_state(|s| {
            s.membership_state
                .effective()
                .voter_ids()
                .collect::<Vec<u64>>()
        })
        .await;
    let joint = vec![0, u64::from(OBSERVER)];
    assert_eq!(voters.expect("the core runs"), joint);
    assert!(new.proposals_held(), "held until the vote moves");
    assert!(voter.is_adopted_receiver(0), "still follows the observer");
    t.stop().await;
}

/// The handed-back log is resumed held, and what its restored state needs is
/// required of the peers before anything is sent.
async fn a_resumed_hand_off_target_is_held_until_published(mode: ReplicationMode) {
    use nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION as LC;
    let t = DurableHandBack::start(mode).await;
    hand_back_to_voter_0(&t.cluster.nodes).await;
    t.voter_0_serves(2, "after the hand-back").await;
    let voter = t.node(0);
    let part = voter.raft_registry().get(0).expect("member");
    part.compact_to_applied(30_000).await.expect("a snapshot");
    let dir = voter.raft_member_dir(0).expect("a data directory");
    crash_members(voter).await;
    let mut node = restart_process(voter);
    node.replication_mode = mode;
    set_promotion_root(&node, t.voter_root.path());
    let engine = match node.engine.local_for_partition(0) {
        Some(engine) => engine.clone(),
        None => node.replica_engine_for(0).await.expect("engine"),
    };
    let held = node
        .resume_handoff_target(0, engine.clone(), node.raft_transport(), dir)
        .await
        .expect("resumed");
    assert!(!held.outbound_released(), "held until published");
    let needs = engine
        .with(|journal| journal.engine().replicated_lenient_completion())
        .await;
    assert!(!needs || node.peers.requires_feature(LC), "latched");
    let part = node.publish_booted_core(0, held).await.expect("published");
    assert!(part.outbound_released());
    part.raft.shutdown().await.ok();
    t.stop().await;
}

macro_rules! in_both_modes {
    ($($body:ident: $quorum:ident, $leader_durable:ident;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $quorum() {
            $body(ReplicationMode::Quorum).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $leader_durable() {
            $body(ReplicationMode::LeaderDurable).await;
        }
    )*};
}

in_both_modes! {
    a_voter_crash_before_the_vote_moves_loses_nothing:
        a_durable_hand_back_voter_crash_quorum,
        a_durable_hand_back_voter_crash_leader_durable;
    a_crash_after_the_vote_moved_keeps_one_leader:
        a_durable_hand_back_lost_completion_quorum,
        a_durable_hand_back_lost_completion_leader_durable;
    a_lost_completion_after_a_second_reservation_keeps_the_lineage:
        a_durable_hand_back_second_reservation_quorum,
        a_durable_hand_back_second_reservation_leader_durable;
    a_retry_finishes_a_failed_marker_retirement:
        a_durable_hand_back_failed_retirement_quorum,
        a_durable_hand_back_failed_retirement_leader_durable;
    a_retry_with_only_a_retirement_left_succeeds:
        a_durable_hand_back_last_retirement_quorum,
        a_durable_hand_back_last_retirement_leader_durable;
    a_retry_after_a_second_reservation_succeeds:
        a_durable_hand_back_retry_second_reservation_quorum,
        a_durable_hand_back_retry_second_reservation_leader_durable;
    a_retry_after_an_onward_hand_off_succeeds:
        a_durable_hand_back_retry_onward_hand_off_quorum,
        a_durable_hand_back_retry_onward_hand_off_leader_durable;
    a_moved_register_is_never_seen_without_its_proof:
        a_durable_hand_back_register_with_proof_quorum,
        a_durable_hand_back_register_with_proof_leader_durable;
    a_fresh_lineage_is_not_a_finished_hand_back:
        a_durable_hand_back_fresh_lineage_quorum,
        a_durable_hand_back_fresh_lineage_leader_durable;
    an_early_announcement_keeps_the_sender_fence:
        a_durable_hand_back_early_announcement_quorum,
        a_durable_hand_back_early_announcement_leader_durable;
    a_crash_in_the_joint_membership_is_finished:
        a_durable_hand_back_joint_crash_quorum,
        a_durable_hand_back_joint_crash_leader_durable;
    a_voter_crash_in_the_joint_membership_is_finished:
        a_durable_hand_back_joint_voter_crash_quorum,
        a_durable_hand_back_joint_voter_crash_leader_durable;
    a_crash_before_the_final_membership_commits_is_finished:
        a_durable_hand_back_uncommitted_crash_quorum,
        a_durable_hand_back_uncommitted_crash_leader_durable;
    slow_votes_still_finish_the_hand_back:
        a_durable_hand_back_slow_votes_quorum,
        a_durable_hand_back_slow_votes_leader_durable;
    a_crash_before_the_marker_retires_is_finished:
        a_durable_hand_back_marker_crash_quorum,
        a_durable_hand_back_marker_crash_leader_durable;
    a_crash_before_the_new_epoch_is_noted_is_finished:
        a_durable_hand_back_unnoted_epoch_quorum,
        a_durable_hand_back_unnoted_epoch_leader_durable;
    a_tick_during_boots_seeding_retires_the_marker:
        a_durable_hand_back_boot_race_quorum,
        a_durable_hand_back_boot_race_leader_durable;
    a_joint_voters_core_recovers_on_its_durable_log:
        a_durable_hand_back_joint_recovery_quorum,
        a_durable_hand_back_joint_recovery_leader_durable;
    a_resumed_hand_off_target_is_held_until_published:
        a_durable_hand_back_held_resume_quorum,
        a_durable_hand_back_held_resume_leader_durable;
}
