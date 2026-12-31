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
    cluster: ServedCluster,
    voter_root: tempfile::TempDir,
    observer_root: tempfile::TempDir,
    /// The registers of the promotion.
    promoted: Vec<(u64, u64)>,
}

impl DurableHandBack {
    async fn start(mode: ReplicationMode) -> Self {
        let cluster = start_served_cluster_in_mode(&[OBSERVER], mode).await;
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
                        let metrics = part.raft.metrics().borrow().clone();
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
        set_promotion_root(&node, root);
        for peer in (0..=OBSERVER).filter(|peer| *peer != n && *peer != other) {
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
        self.node(other).peers.heal_node(n).await;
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
async fn a_durable_hand_back_survives_restarts(mode: ReplicationMode) {
    let mut t = DurableHandBack::start(mode).await;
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
    a_durable_hand_back_survives_restarts(ReplicationMode::Quorum).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_hand_back_survives_restarts_leader_durable() {
    a_durable_hand_back_survives_restarts(ReplicationMode::LeaderDurable).await;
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

/// The observer crashes with the final membership in its log but not committed:
/// voter 0 holds only the joint one. Voter 0 cannot win against the longer log
/// and the observer no longer votes, so the observer must campaign to finish
/// the move. No operator command is needed.
async fn a_crash_before_the_final_membership_commits_is_finished(mode: ReplicationMode) {
    use openraft::storage::RaftLogStorageExt;
    type Entry = openraft::Entry<crate::raft::RaftConfig>;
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
    for p in 0..3u64 {
        let observer = t.observer();
        let part = observer.raft_registry().get(p).expect("member");
        let metrics = part.raft.metrics().borrow().clone();
        let last = metrics.last_applied.expect("applied");
        assert_eq!(metrics.last_log_index, Some(last.index), "p{p}");
        let members: std::collections::BTreeMap<u64, _> = metrics
            .membership_config
            .membership()
            .nodes()
            .map(|(id, n)| (*id, n.clone()))
            .collect();
        let entry = |index: u64, configs: &[u64]| Entry {
            log_id: openraft::LogId::new(metrics.vote.leader_id, index),
            payload: openraft::EntryPayload::Membership(openraft::Membership::new(
                configs
                    .iter()
                    .map(|v| std::collections::BTreeSet::from([*v]))
                    .collect(),
                members.clone(),
            )),
        };
        let joint = entry(last.index + 1, &[u64::from(OBSERVER), 0]);
        append_as(t.node(0), p, &part, vec![joint.clone()], None).await;
        let dir = observer.raft_member_dir(p).expect("a data directory");
        unfinished.push((dir, vec![joint, entry(last.index + 2, &[0])]));
    }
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
    t.finishes(false, "after the uncommitted final membership")
        .await;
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
    a_retry_finishes_a_failed_marker_retirement:
        a_durable_hand_back_failed_retirement_quorum,
        a_durable_hand_back_failed_retirement_leader_durable;
    a_crash_in_the_joint_membership_is_finished:
        a_durable_hand_back_joint_crash_quorum,
        a_durable_hand_back_joint_crash_leader_durable;
    a_crash_before_the_final_membership_commits_is_finished:
        a_durable_hand_back_uncommitted_crash_quorum,
        a_durable_hand_back_uncommitted_crash_leader_durable;
}
