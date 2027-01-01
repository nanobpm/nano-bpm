//! #4878: after a restart a follower holds nothing and is sent its partitions
//! again. If their leader is lost before that first copy is complete, the
//! partial follower does not lead in its place.

use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use super::received_progress_rf3::{
    create, eventually, gate_lineages, holds_all, leads, progress, shut_down,
};
use super::*;

const WAIT: std::time::Duration = std::time::Duration::from_millis(20);

struct Cluster {
    nodes: [ServerImpl; 3],
    states: [RecoveryState; 3],
    handles: Vec<tokio::task::JoinHandle<()>>,
    roots: [tempfile::TempDir; 3],
    /// Every acknowledged instance of partition 0.
    keys: Vec<u64>,
}

impl Cluster {
    /// Node 0 leads partition 0 from its disk, both others caught up.
    async fn boot() -> Self {
        Self::boot_at(1).await
    }

    /// The same, with node 0 leading at `epoch`: 0 is the original lineage,
    /// which no promotion announced.
    async fn boot_at(epoch: u64) -> Self {
        let (node0, node1, node2, handles) = boot_rf3_intake_cluster_cfg2(false, true).await;
        let roots = gate_lineages([&node0, &node1, &node2]).await;
        // The members of this fixture are in memory; a promoted one is durable.
        if epoch > 0 {
            node0.promote_partition(0, epoch).await;
        }
        let keys = vec![create(&node0).await];
        let mut c = Self {
            nodes: [node0, node1, node2],
            states: [(); 3].map(|()| RecoveryState::default()),
            handles,
            roots,
            keys,
        };
        c.catch_up(0, &[1, 2]).await;
        c
    }

    async fn tick(&mut self, nodes: &[usize]) {
        for &n in nodes {
            self.nodes[n]
                .leader_durable_recovery_tick(1, &mut self.states[n])
                .await;
        }
    }

    async fn write(&mut self, leader: usize, count: usize) {
        for _ in 0..count {
            self.keys.push(create(&self.nodes[leader]).await);
        }
    }

    /// Ticks until `followers` hold and applied all that `leader` has.
    async fn catch_up(&mut self, leader: usize, followers: &[usize]) {
        let mut all = followers.to_vec();
        all.push(leader);
        for _ in 0..500 {
            self.tick(&all).await;
            let has = progress(&self.nodes[leader]);
            let mut whole = has.0 == has.1;
            for &n in followers {
                whole = whole
                    && progress(&self.nodes[n]) == has
                    && holds_all(&self.nodes[n], &self.keys).await
                    && self.caught_up(n).await;
            }
            if whole {
                return;
            }
            tokio::time::sleep(WAIT).await;
        }
        let mut each = Vec::new();
        for &n in &all {
            let node = &self.nodes[n];
            let whole = holds_all(node, &self.keys).await;
            let report = node.replica_lineage_report(None).await;
            each.push((n, progress(node), whole, report["partitions"]["0"].clone()));
        }
        panic!("nodes {followers:?} did not catch up with node {leader}: {each:?}");
    }

    /// What node `n` tells its peers about its copy of partition 0.
    async fn caught_up(&self, n: usize) -> bool {
        self.nodes[n].replica_lineage_report(None).await["partitions"]["0"]["caught_up"] == true
    }

    /// From now on node `n` receives no log entry past the first `entries`.
    fn cut(&self, n: usize, entries: Option<u64>) {
        *self.nodes[n]
            .rebuild_depth_probe
            .cut_first_copy
            .lock()
            .expect("probe lock") = entries.map(|e| (0, e));
    }

    /// Restarts node `n`'s member as a process restart does: its copy was in
    /// memory, so it holds nothing.
    async fn restart_empty(&self, n: usize) {
        let node = &self.nodes[n];
        let old = node.raft_registry().get(0).expect("a member");
        old.crash().await.expect("a crash");
        drop(old);
        node.raft_registry().remove_for_test(0);
        let engine = node.rebuild_engine_for_receiver(0).await.expect("engine");
        let transport = node.raft_transport_for_start().await;
        let part =
            crate::raft::RaftPartition::bootstrap_fresh_receiver(n as u64, 0, engine, transport)
                .await
                .expect("a fresh receiver");
        node.install_member(Arc::new(part));
    }

    /// Restarts node `n` and lets it receive the first `entries` log entries
    /// only.
    async fn restart_partially(&self, n: usize, entries: u64) {
        let node = &self.nodes[n];
        self.cut(n, Some(entries));
        self.restart_empty(n).await;
        assert!(
            eventually(|| progress(node).0 == Some(entries - 1)).await,
            "node {n} received {:?}, not {entries} entries",
            progress(node)
        );
        assert!(!self.caught_up(n).await, "a restarted follower starts over");
    }

    /// Restarts node `n` with the operator's override.
    async fn restart_with_override(&mut self, n: usize) {
        let node = &self.nodes[n];
        node.promotion_epoch.lock().expect("register").remove(&0);
        node.restart_lineage_gate();
        self.restart_empty(n).await;
        node.read_lineages_at_boot(|_| true).await;
        node.rebuild_depth_probe.lead_from_empty.store(true, SeqCst);
        self.states[n] = RecoveryState::default();
        assert_eq!(progress(node).0, None, "the restart drops its part");
    }

    /// The process of `n` is gone: nobody reaches it.
    async fn stop(&self, n: usize) {
        let part = self.nodes[n].raft_registry().get(0).expect("a member");
        part.crash().await.expect("a crash");
        drop(part);
        for (other, node) in self.nodes.iter().enumerate() {
            if other != n {
                node.peers.fail_node(n as u32).await;
            }
        }
    }

    /// The process of `n` starts again on the disk it left.
    async fn start_again(&self, n: usize) {
        let node = &self.nodes[n];
        node.raft_registry().remove_for_test(0);
        node.promotion_epoch.lock().expect("register").remove(&0);
        node.restart_lineage_gate();
        for (other, node) in self.nodes.iter().enumerate() {
            if other != n {
                node.peers.heal_node(n as u32).await;
            }
        }
        node.read_lineages_at_boot(|_| false).await;
        node.settle_lineage_peers();
    }

    async fn wait_leads(&mut self, leader: usize, running: &[usize]) {
        for _ in 0..500 {
            self.tick(running).await;
            if leads(&self.nodes[leader], leader as u64) {
                return;
            }
            tokio::time::sleep(WAIT).await;
        }
        panic!(
            "node {leader} does not lead: {}",
            self.nodes[leader].held_lineage_debug()
        );
    }

    async fn end(self) {
        for node in &self.nodes {
            shut_down(node).await;
        }
        for h in self.handles {
            h.abort();
        }
    }
}

/// Everything was restarted, and node 0 is lost while it sends the others their
/// first copy. Returns how many entries each of them received.
async fn leader_lost_during_the_first_copy() -> (Cluster, u64) {
    let mut c = Cluster::boot().await;
    let part = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.write(0, 5).await;
    c.catch_up(0, &[1, 2]).await;
    c.restart_partially(1, part).await;
    c.restart_partially(2, part).await;
    let all = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.stop(0).await;

    for _ in 0..10 {
        c.tick(&[1, 2]).await;
        for n in [1, 2] {
            assert!(!leads(&c.nodes[n], n as u64), "partial node {n} leads");
        }
    }
    let status = c.nodes[1].held_lineage_debug();
    let line = status
        .lines()
        .find(|l| l.contains("partition=0 "))
        .expect("node 1 says why");
    for said in [
        format!("({part} of {all} log entries)"),
        "node 0, which may".to_string(),
        "node 0 does not answer".to_string(),
        format!("node 2 holds {part} log entries of the same lineage, maybe only a part"),
        "NANOBPMN_LEAD_FROM_EMPTY=1".to_string(),
    ] {
        assert!(line.contains(&said), "no {said:?} in {line}");
    }
    (c, part)
}

/// A restarted follower says when it knows whose lineage it copies, also when
/// that is an original one, which no promotion announced.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_restarted_follower_reports_the_lineage_it_follows() {
    for epoch in [0, 1] {
        let mut c = Cluster::boot_at(epoch).await;
        let node = &c.nodes[1];
        node.promotion_epoch.lock().expect("register").remove(&0);
        node.restart_lineage_gate();
        c.restart_empty(1).await;
        // Boot, as in `gate_lineages`.
        c.nodes[1].read_lineages_at_boot(|_| true).await;
        c.nodes[1].settle_lineage_peers();
        assert_eq!(c.nodes[1].lineage_epoch(0), None);
        c.catch_up(0, &[1, 2]).await;
        for _ in 0..500 {
            if c.nodes[1].lineage_epoch(0).is_some() {
                break;
            }
            c.tick(&[0, 1, 2]).await;
            tokio::time::sleep(WAIT).await;
        }
        assert_eq!(c.nodes[1].lineage_epoch(0), Some(epoch));
        c.end().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_waits_for_the_leader_it_lost_during_the_first_copy() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    c.start_again(0).await;
    c.cut(1, None);
    c.cut(2, None);
    c.wait_leads(0, &[0, 1, 2]).await;
    assert!(holds_all(&c.nodes[0], &c.keys).await, "work is lost");
    c.write(0, 1).await;
    c.catch_up(0, &[1, 2]).await;
    assert!(!c.nodes[1].held_lineage_debug().contains("partition=0 "));
    c.end().await;
}

/// The override needs a restart, which drops the restarted node's part. The
/// other partial follower then leads with its own: one restart is enough.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn one_restart_with_the_override_lets_the_remaining_part_lead() {
    let (mut c, part) = leader_lost_during_the_first_copy().await;
    c.cut(1, None);
    c.cut(2, None);
    c.restart_with_override(1).await;
    assert_eq!(progress(&c.nodes[2]).0, Some(part - 1));
    c.wait_leads(2, &[1, 2]).await;
    c.keys.truncate(1);
    assert!(
        holds_all(&c.nodes[2], &c.keys).await,
        "it leads from its part"
    );
    c.write(2, 1).await;
    c.catch_up(2, &[1]).await;
    c.end().await;
}

/// No other replica runs: the restarted node leads from nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_override_on_the_only_running_node_leads_from_nothing() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    c.cut(1, None);
    c.stop(2).await;
    c.restart_with_override(1).await;
    c.wait_leads(1, &[1]).await;
    assert!(!holds_all(&c.nodes[1], &c.keys[..1]).await);
    c.end().await;
}

/// The lost leader comes back without its disk, or an empty node replaces it:
/// everybody answered, so the longest part leads and no survivor restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_empty_replacement_lets_the_longest_part_lead() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    c.cut(1, None);
    c.cut(2, None);
    std::fs::remove_dir_all(c.roots[0].path().join("raft")).expect("an emptied disk");
    c.start_again(0).await;
    c.wait_leads(1, &[0, 1, 2]).await;
    c.keys.truncate(1);
    assert!(
        holds_all(&c.nodes[1], &c.keys).await,
        "it leads from its part"
    );
    c.end().await;
}

/// Only one partial follower runs. An empty replacement of the leader leaves
/// the other replica silent, so it is not enough; with the override it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_replacement_with_the_override_lets_the_only_remaining_part_lead() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    let status = c.nodes[1].held_lineage_debug();
    assert!(
        status.contains("(with NANOBPMN_LEAD_FROM_EMPTY=1 if another replica is down too)"),
        "{status}"
    );
    c.cut(1, None);
    c.stop(2).await;
    std::fs::remove_dir_all(c.roots[0].path().join("raft")).expect("an emptied disk");
    c.start_again(0).await;
    for _ in 0..10 {
        c.tick(&[0, 1]).await;
        assert!(!leads(&c.nodes[0], 0) && !leads(&c.nodes[1], 1));
    }
    let status = c.nodes[1].held_lineage_debug();
    assert!(
        status.contains("node 2, which may hold the rest"),
        "{status}"
    );

    c.nodes[0]
        .rebuild_depth_probe
        .lead_from_empty
        .store(true, SeqCst);
    c.wait_leads(1, &[0, 1]).await;
    c.keys.truncate(1);
    assert!(
        holds_all(&c.nodes[1], &c.keys).await,
        "it leads from its part"
    );
    c.write(1, 1).await;
    c.catch_up(1, &[0]).await;
    c.end().await;
}

/// Both followers caught up once and are behind again, as they always are
/// under load. That does not delay the failover.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_follower_that_caught_up_once_takes_over_at_once() {
    let mut c = Cluster::boot().await;
    let received = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.cut(1, Some(received));
    c.cut(2, Some(received));
    c.write(0, 3).await;
    assert_eq!(progress(&c.nodes[1]).0, Some(received - 1), "it is behind");
    assert!(c.caught_up(1).await && c.caught_up(2).await);
    c.stop(0).await;
    c.cut(1, None);
    c.cut(2, None);
    for _ in 0..500 {
        c.tick(&[1]).await;
        let status = c.nodes[1].held_lineage_debug();
        assert!(!status.contains("partition=0 "), "it waited: {status}");
        if leads(&c.nodes[1], 1) {
            break;
        }
        tokio::time::sleep(WAIT).await;
    }
    assert!(leads(&c.nodes[1], 1));
    c.end().await;
}

/// Node 1's first copy is not complete when node 0 is lost, but node 2 caught
/// up: it leads at once, and node 1 starts its copy over from node 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_leader_starts_the_first_copy_over() {
    let mut c = Cluster::boot().await;
    let part = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.write(0, 5).await;
    c.catch_up(0, &[1, 2]).await;
    c.restart_partially(1, part).await;
    c.stop(0).await;
    c.tick(&[1]).await;
    c.tick(&[1]).await;
    assert!(!leads(&c.nodes[1], 1), "node 2 holds more");
    c.wait_leads(2, &[1, 2]).await;
    c.write(2, 5).await;
    c.cut(1, None);
    c.catch_up(2, &[1]).await;

    // The new leader is lost during a first copy too: the same rule holds.
    let part = progress(&c.nodes[2]).0.expect("entries") + 1;
    c.write(2, 5).await;
    c.catch_up(2, &[1]).await;
    c.restart_partially(1, part).await;
    c.stop(2).await;
    for _ in 0..10 {
        c.tick(&[1]).await;
        assert!(!leads(&c.nodes[1], 1), "a partial copy leads");
    }
    let status = c.nodes[1].held_lineage_debug();
    assert!(
        status.contains("node 2, which may hold the rest"),
        "{status}"
    );
    c.start_again(2).await;
    c.cut(1, None);
    c.wait_leads(2, &[1, 2]).await;
    c.catch_up(2, &[1]).await;
    c.end().await;
}

/// While its copy is stopped, a follower still tells a stale leader about the
/// newer vote: that leader steps down on this answer, but retries an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_follower_with_a_stopped_copy_still_rejects_a_stale_leader() {
    use openraft::async_runtime::WatchReceiver as _;
    use openraft::raft::AppendEntriesRequest;

    use crate::oraft::{Entry, EntryPayload, LogId, StoredMembership, Vote, leader_id};
    use crate::raft_net::{
        AppendEntriesResponse, InstallSnapshotRequest, RaftRpcRequest, RaftRpcResponse,
        TransferMeta,
    };

    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    let metrics = node
        .raft_registry()
        .get(0)
        .expect("a member")
        .raft
        .metrics();
    let (vote, last) = {
        let m = metrics.borrow_watched();
        (m.vote, m.last_log_index.expect("entries"))
    };
    c.cut(1, Some(last + 1));
    let append = |vote: Vote, prev_log_id| {
        let req = RaftRpcRequest::AppendEntries(AppendEntriesRequest {
            vote,
            prev_log_id,
            entries: vec![Entry {
                log_id: LogId::new(
                    leader_id(vote.leader_id.term, vote.leader_id.node_id),
                    last + 1,
                ),
                payload: EntryPayload::Blank,
            }],
            leader_commit: None,
        });
        serde_json::to_string(&req).expect("a request")
    };

    let stale = append(Vote::new_committed(0, 0), None);
    let answer = node
        .dispatch_raft_rpc(0, &stale, false)
        .await
        .expect("a rejection, not an error");
    match serde_json::from_value(answer).expect("a raft answer") {
        RaftRpcResponse::AppendEntries(AppendEntriesResponse::HigherVote(newer)) => {
            assert_eq!(newer, vote);
        }
        other => panic!("not a rejection: {other:?}"),
    }

    // What the current leader sent past the limit is not acknowledged.
    let current = append(vote, None);
    let (status, why) = node
        .dispatch_raft_rpc(0, &current, false)
        .await
        .expect_err("no acknowledgement");
    assert_eq!((status, why.as_str()), (500, "the first copy is cut off"));

    // The same for a snapshot past the limit, none of which is received.
    let snapshot = |vote: Vote| {
        let leader = leader_id(vote.leader_id.term, vote.leader_id.node_id);
        let req = RaftRpcRequest::InstallSnapshot(InstallSnapshotRequest {
            vote,
            meta: TransferMeta {
                last_log_id: Some(LogId::new(leader, last + 1)),
                last_membership: StoredMembership::default(),
                snapshot_id: String::new(),
            },
            offset: 0,
            data: vec![0; 8],
            done: true,
        });
        serde_json::to_string(&req).expect("a request")
    };
    let answer = node
        .dispatch_raft_rpc(0, &snapshot(Vote::new_committed(0, 0)), false)
        .await
        .expect("a rejection, not an error");
    match serde_json::from_value(answer).expect("a raft answer") {
        RaftRpcResponse::InstallSnapshot(newer) => assert_eq!(newer.vote, vote),
        other => panic!("not a rejection: {other:?}"),
    }
    let (status, why) = node
        .dispatch_raft_rpc(0, &snapshot(vote), false)
        .await
        .expect_err("no acknowledgement");
    assert_eq!((status, why.as_str()), (500, "the first copy is cut off"));
    assert_eq!(progress(node).0, Some(last), "nothing was received");
    c.end().await;
}

/// Hands partition 0's group from `from` to `to`; `from` stays a follower.
async fn hand_over(c: &Cluster, from: usize, to: usize) {
    let member = |n: usize| c.nodes[n].raft_registry().get(0).expect("a member");
    let voters = vec![to as u64];
    member(from).change_voters_to(voters).await.expect("sent");
    let leads = member(to).wait_for_self_leadership(WAIT * 500).await;
    assert!(leads.expect("the core runs"), "node {to} does not lead");
    member(to)
        .add_learner(
            from as u64,
            openraft::BasicNode::new(format!("node {from}")),
        )
        .await
        .expect("a follower");
}

/// #5040: node 1 was the only voter, handed the group to node 0 and restarted
/// empty. Its first copy stops before that hand-off, where the log still names
/// node 1 as the only voter. It does not lead by that, not even when the
/// recovery asks it to, and it takes the rest from node 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_former_sole_voter_copies_past_its_old_membership() {
    let c = Cluster::boot().await;
    hand_over(&c, 0, 1).await;
    let part = progress(&c.nodes[1]).0.expect("entries") + 1;
    hand_over(&c, 1, 0).await;

    c.restart_partially(1, part).await;
    let copy = c.nodes[1].raft_registry().get(0).expect("a member");
    assert_eq!(copy.effective_voter_ids().await.expect("answers"), [1]);
    let leads_beside = copy.wait_for_self_leadership(WAIT * 100).await;
    assert!(!leads_beside.expect("runs"), "it leads beside node 0");
    assert_eq!(c.nodes[1].elect_sole_voter_core(0, &copy).await, None);
    assert!(leads(&c.nodes[0], 0));

    c.cut(1, None);
    let whole = || progress(&c.nodes[1]) == progress(&c.nodes[0]);
    assert!(eventually(whole).await, "node 1 refuses its leader");
    assert_eq!(copy.effective_voter_ids().await.expect("answers"), [0]);
    assert!(holds_all(&c.nodes[1], &c.keys).await);
    drop(copy);
    c.end().await;
}
