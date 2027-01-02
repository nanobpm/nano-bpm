//! #4878: after a restart a follower holds nothing and is sent its partitions
//! again. If their leader is lost before that first copy is complete, the
//! partial follower does not lead in its place.

use std::sync::Arc;
use std::sync::atomic::Ordering::SeqCst;

use super::received_progress_rf3::{
    create, eventually, gate_lineages, holds_all, hosted_progress, leads, progress, shut_down,
};
use super::*;
use crate::self_promotion::GaveUp;

const WAIT: std::time::Duration = std::time::Duration::from_millis(20);

struct Cluster {
    nodes: [ServerImpl; 3],
    states: [RecoveryState; 3],
    handles: Vec<tokio::task::JoinHandle<()>>,
    roots: [tempfile::TempDir; 3],
    /// Every acknowledged instance of partition 0.
    keys: Vec<u64>,
    /// The partition 0 rebuild lock of a node, from [`Cluster::keep_rebuilding`].
    rebuilding: Option<tokio::sync::OwnedMutexGuard<()>>,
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
            rebuilding: None,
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

    /// Node `n` is busy with an announcement: until the next `catch_up` has seen
    /// all entries arrive, its ticks cannot look at whom it follows.
    async fn keep_rebuilding(&mut self, n: usize) {
        let lock = self.nodes[n].partition_rebuild_lock(0);
        self.rebuilding = Some(lock.lock_owned().await);
    }

    /// Why node `n` does not lead partition 0, if it says so.
    fn reason(&self, n: usize) -> Option<String> {
        let status = self.nodes[n].held_lineage_debug();
        let mut lines = status.lines();
        lines
            .find(|l| l.contains("partition=0 "))
            .map(str::to_string)
    }

    /// Ticks until `followers` hold and applied all that `leader` has, and none
    /// of them says any more why it does not lead. Only a tick withdraws that,
    /// and the entries can arrive without one that did (#5273).
    async fn catch_up(&mut self, leader: usize, followers: &[usize]) {
        let mut all = followers.to_vec();
        all.push(leader);
        for _ in 0..500 {
            self.tick(&all).await;
            let has = hosted_progress(&self.nodes[leader]);
            let mut whole = has.is_some_and(|has| has.0 == has.1);
            for &n in followers {
                whole = whole
                    && hosted_progress(&self.nodes[n]) == has
                    && holds_all(&self.nodes[n], &self.keys).await
                    && self.caught_up(n).await;
            }
            if whole {
                self.rebuilding = None;
                if all.iter().all(|&n| self.reason(n).is_none()) {
                    return;
                }
            }
            tokio::time::sleep(WAIT).await;
        }
        let mut each = Vec::new();
        for &n in &all {
            let node = &self.nodes[n];
            let whole = holds_all(node, &self.keys).await;
            let report = node.replica_lineage_report(None).await;
            let report = report["partitions"]["0"].clone();
            each.push((n, progress(node), whole, report, self.reason(n)));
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
        self.host_empty(n).await;
    }

    /// Hosts an empty member on node `n`, as a boot does that holds nothing.
    async fn host_empty(&self, n: usize) {
        let node = &self.nodes[n];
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
        node.receiver_adopted.lock().expect("adopted").remove(&0);
        node.restart_lineage_gate();
        for (other, node) in self.nodes.iter().enumerate() {
            if other != n {
                node.peers.heal_node(n as u32).await;
            }
        }
        node.read_lineages_at_boot(|_| false).await;
        if !node.lineage_held(0) {
            self.host_empty(n).await;
        }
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

    /// Ticks until one of `running` leads, and returns it.
    async fn wait_failover(&mut self, running: &[usize]) -> usize {
        for _ in 0..500 {
            self.tick(running).await;
            if let Some(&n) = running.iter().find(|&&n| leads(&self.nodes[n], n as u64)) {
                return n;
            }
            tokio::time::sleep(WAIT).await;
        }
        panic!("none of the nodes {running:?} leads");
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
    let line = c.reason(1).expect("node 1 says why");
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
    the_lost_leader_returns(false).await;
}

/// #5273: the same while node 1 is busy with an announcement. It receives all
/// entries before a tick of its own could see that its leader is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_busy_follower_stops_waiting_for_the_leader_that_returned() {
    the_lost_leader_returns(true).await;
}

async fn the_lost_leader_returns(busy_follower: bool) {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    if busy_follower {
        c.keep_rebuilding(1).await;
    }
    c.start_again(0).await;
    c.cut(1, None);
    c.cut(2, None);
    c.wait_leads(0, &[0, 1, 2]).await;
    assert!(holds_all(&c.nodes[0], &c.keys).await, "work is lost");
    c.write(0, 1).await;
    if busy_follower {
        assert!(c.reason(1).is_some(), "no tick could withdraw it yet");
    }
    c.catch_up(0, &[1, 2]).await;
    assert_eq!(c.reason(1), None, "it follows node 0 again");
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

/// Moves all that the disk mounted at `from` holds to `to`.
fn move_entries(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).expect("listing") {
        let entry = entry.expect("an entry");
        std::fs::rename(entry.path(), to.join(entry.file_name())).expect("moved");
    }
}

/// The lost leader comes back without its disk, or an empty node replaces it:
/// everybody answered, so the longest part leads and no survivor restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_empty_replacement_lets_the_longest_part_lead() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    let entries = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.cut(1, None);
    c.cut(2, None);
    let original = tempfile::tempdir().expect("tempdir");
    move_entries(c.roots[0].path(), original.path());
    c.start_again(0).await;
    c.wait_leads(1, &[0, 1, 2]).await;
    c.keys.truncate(1);
    assert!(
        holds_all(&c.nodes[1], &c.keys).await,
        "it leads from its part"
    );

    // #5100: the lost disk returns. The part began without what is on it.
    c.stop(0).await;
    let replacement = tempfile::tempdir().expect("tempdir");
    move_entries(c.roots[0].path(), replacement.path());
    move_entries(original.path(), c.roots[0].path());
    c.return_owner_that_never_claimed(&[1, 2]).await;
    c.assert_owner_kept(entries);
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
        assert_eq!(c.reason(1), None, "it waited");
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

impl Cluster {
    /// Node 0 returns on the disk it left, as an owner whose first boot never
    /// claimed an epoch: its log is not stamped, so any lineage a survivor
    /// promoted is newer.
    async fn return_owner_that_never_claimed(&mut self, running: &[usize]) {
        let dir = self.nodes[0].raft_member_dir(0).expect("dir");
        crate::self_promotion::unstamp(&dir).expect("unstamped");
        self.start_again(0).await;
        let copy = self.nodes[0].known_disk_copy(0).expect("a copy");
        assert!(copy.0 == 0 && copy.1 > 0, "{copy:?}");
        for n in [1, 2] {
            self.cut(n, None);
        }
        let mut all = running.to_vec();
        all.push(0);
        for _ in 0..500 {
            self.tick(&all).await;
            if holds_all(&self.nodes[0], &self.keys).await && self.caught_up(0).await {
                return;
            }
            tokio::time::sleep(WAIT).await;
        }
        panic!("the owner did not join the new lineage");
    }

    /// The copies of partition 0 that node 0 kept for the operator.
    fn kept_by_owner(&self) -> Vec<std::path::PathBuf> {
        let dir = self.nodes[0].raft_member_dir(0).expect("dir");
        std::fs::read_dir(dir.parent().expect("raft dir"))
            .expect("listing")
            .map(|e| e.expect("an entry").path())
            .filter(|p| p.to_string_lossy().contains(".diverged-"))
            .collect()
    }

    /// Node 0 kept its copy once, with all `entries` of its log.
    fn assert_owner_kept(&self, entries: u64) {
        let kept = self.kept_by_owner();
        assert_eq!(kept.len(), 1, "{kept:?}");
        let found = crate::self_promotion::inspect(&kept[0], false).expect("a copy");
        assert_eq!(found.history.entries, entries, "{kept:?}");
    }
}

/// #5100: the survivor led from nothing, then restarted, so what it tells the
/// returning owner comes from its disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_owner_keeps_its_copy_when_the_new_lineage_began_from_nothing() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    let entries = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.cut(1, None);
    c.stop(2).await;
    c.restart_with_override(1).await;
    c.wait_leads(1, &[1]).await;
    c.keys.clear();
    c.stop(1).await;
    c.nodes[1]
        .rebuild_depth_probe
        .lead_from_empty
        .store(false, SeqCst);
    c.start_again(1).await;
    c.wait_leads(1, &[1]).await;

    c.return_owner_that_never_claimed(&[1]).await;
    c.assert_owner_kept(entries);
    c.end().await;
}

/// #5111: the survivor led from part of a first copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_owner_keeps_its_copy_when_the_new_lineage_began_from_a_part() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    let entries = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.cut(1, None);
    c.cut(2, None);
    c.restart_with_override(1).await;
    c.wait_leads(2, &[1, 2]).await;
    c.keys.truncate(1);

    c.return_owner_that_never_claimed(&[1, 2]).await;
    c.assert_owner_kept(entries);
    c.end().await;
}

/// The other side of the rule: a survivor that had caught up takes over, even
/// with the override set, and the owner's older copy is replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_ordinary_takeover_replaces_the_owners_copy() {
    let mut c = Cluster::boot().await;
    c.write(0, 3).await;
    c.catch_up(0, &[1, 2]).await;
    c.nodes[1]
        .rebuild_depth_probe
        .lead_from_empty
        .store(true, SeqCst);
    c.stop(0).await;
    c.wait_leads(1, &[1, 2]).await;

    c.return_owner_that_never_claimed(&[1, 2]).await;
    assert!(c.kept_by_owner().is_empty(), "{:?}", c.kept_by_owner());
    c.end().await;
}

/// The survivor that gave the owner's data up is replaced by a follower of its
/// lineage, in an ordinary takeover: the owner's copy is still not in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_owner_keeps_its_copy_when_a_follower_took_the_new_lineage_over() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    let entries = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.cut(1, None);
    c.cut(2, None);
    c.restart_with_override(1).await;
    c.wait_leads(2, &[1, 2]).await;
    c.nodes[1]
        .rebuild_depth_probe
        .lead_from_empty
        .store(false, SeqCst);
    c.keys.truncate(1);
    c.write(2, 1).await;
    c.catch_up(2, &[1]).await;
    c.stop(2).await;
    c.wait_leads(1, &[1]).await;

    c.return_owner_that_never_claimed(&[1]).await;
    c.assert_owner_kept(entries);
    c.end().await;
}

/// Its copy is kept once: a copy of the new lineage itself is an ordinary one,
/// so the takeovers that follow replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_owner_that_joined_the_new_lineage_keeps_no_more_copies() {
    let (mut c, _) = leader_lost_during_the_first_copy().await;
    let entries = progress(&c.nodes[0]).0.expect("entries") + 1;
    c.cut(1, None);
    c.cut(2, None);
    c.restart_with_override(1).await;
    c.wait_leads(2, &[1, 2]).await;
    // The takeovers below are ordinary ones.
    c.nodes[1]
        .rebuild_depth_probe
        .lead_from_empty
        .store(false, SeqCst);
    c.keys.truncate(1);
    c.return_owner_that_never_claimed(&[1, 2]).await;
    for _ in 0..2 {
        // The owner takes its partition back, so its copy is on disk.
        c.wait_leads(0, &[0, 1, 2]).await;
        c.catch_up(0, &[1, 2]).await;
        c.stop(0).await;
        let leader = c.wait_failover(&[1, 2]).await;
        c.start_again(0).await;
        let copy = c.nodes[0].known_disk_copy(0).expect("a copy");
        assert!(copy.1 > 0, "{copy:?}");
        c.catch_up(leader, &[0]).await;
    }
    c.assert_owner_kept(entries);
    c.end().await;
}

impl Cluster {
    /// What node `n` tells its peers that its lineage of partition 0 gave up.
    async fn reported_loss(&self, n: usize) -> GaveUp {
        let report = self.nodes[n].replica_lineage_report(None).await;
        serde_json::from_value(report["partitions"]["0"]["gave_up"].clone()).expect("a loss")
    }

    /// What the directory of node `n` says that its lineage gave up.
    fn stored_loss(&self, n: usize) -> GaveUp {
        let dir = self.nodes[n].raft_member_dir(0).expect("dir");
        crate::self_promotion::inspect(&dir, false)
            .expect("a copy")
            .gave_up
    }
}

/// The reservation of a hand-off discards the directory, so a copy that must
/// be kept is marked before it, not when the receiver is built.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_handoff_marks_the_copy_to_keep_before_it_is_reserved() {
    let (c, _) = leader_lost_during_the_first_copy().await;
    let dir = c.nodes[0].raft_member_dir(0).expect("dir");
    crate::self_promotion::unstamp(&dir).expect("unstamped");
    c.start_again(0).await;
    // Node 1 does not lead at epoch 7, so it cannot vouch for that lineage.
    let node = &c.nodes[0];
    node.fail_handoff_reservation.store(true, SeqCst);
    node.handle_handoff_ack(0, 7, true, Some(1)).await;
    assert!(
        dir.with_extension("keep.json").exists(),
        "the copy is marked although nothing was reserved"
    );
    crate::self_promotion::discard_or_keep(&dir).expect("discarded");
    assert_eq!(c.kept_by_owner().len(), 1);
    c.end().await;
}

/// A report never joins one lineage's leadership and history with what another
/// one gave up.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_report_read_across_an_adoption_says_nothing() {
    let c = Cluster::boot().await;
    c.nodes[0].follow_loss(0, GaveUp::Lost(7));
    assert_eq!(c.reported_loss(0).await, GaveUp::Lost(7));
    *c.nodes[0]
        .rebuild_depth_probe
        .adopt_during_report
        .lock()
        .expect("probe lock") = Some(0);
    let report = c.nodes[0].replica_lineage_report(None).await;
    let report = &report["partitions"]["0"];
    assert!(report["history"].is_null(), "{report}");
    assert_eq!(report["gave_up"], "Unknown");
    c.end().await;
}

/// A node that booted empty and was sent a copy still answers its peers: the
/// report takes no lock twice, or no partition of a new cluster gets a leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_node_that_received_its_first_copy_answers_its_peers() {
    let c = Cluster::boot().await;
    let node = c.nodes[1].clone();
    node.received_onto_an_empty_disk(0);
    // On a thread of its own: one that locks itself out can only be left behind.
    let (answer, answered) = tokio::sync::oneshot::channel();
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let _ = answer.send(runtime.block_on(node.replica_lineage_report(None)));
    });
    let report = tokio::time::timeout(std::time::Duration::from_secs(30), answered)
        .await
        .expect("the report takes a lock that it holds")
        .expect("a report");
    let report = &report["partitions"]["0"];
    assert!(!report["history"].is_null(), "{report}");
    assert_eq!(report["gave_up"], "Unknown");
    c.end().await;
}

/// A view that was read before the receiver was installed is about whatever
/// this node followed then.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_older_view_does_not_change_what_a_new_receiver_follows() {
    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    let old = node.lineage_view().await.expect("the gate applies");
    node.follow_loss(0, GaveUp::Lost(7));
    node.track_lineage(0, Some(0), &old).await;
    assert_eq!(c.reported_loss(1).await, GaveUp::Lost(7));
    let new = node.lineage_view().await.expect("the gate applies");
    node.track_lineage(0, Some(0), &new).await;
    let told = c.reported_loss(0).await;
    assert!(
        !matches!(told, GaveUp::Unknown | GaveUp::Lost(7)),
        "{told:?}"
    );
    assert_eq!(c.reported_loss(1).await, told);
    c.end().await;
}

/// Node 1 still holds node 0's old log when node 0 reports a newer lineage: it
/// calls that log neither newer nor one that gave the same up, whether it was
/// installed for the old lineage or only heard of it in a report.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_newer_lineage_of_the_same_leader_does_not_relabel_the_old_log() {
    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    for announced in [true, false] {
        if !announced {
            node.promotion_epoch.lock().expect("register").remove(&0);
        }
        let view = node.lineage_view().await.expect("the gate applies");
        node.track_lineage(0, Some(0), &view).await;
        let before = node.replica_lineage_report(None).await["partitions"]["0"].clone();
        assert_eq!(before["history"]["epoch"], 1, "{before}");

        let newer = serde_json::json!({"partitions": {"0": {
            "leads": true,
            "history": {"epoch": 9, "term": 1, "entries": 3},
            "caught_up": true,
            "gave_up": {"Lost": 9},
        }}});
        // Node 1 asks for the announcement again, which cannot get through: it
        // would adopt the real one in the next round, once the register is
        // gone.
        node.peers.fail_node(0).await;
        let view = node.lineage_view().await.expect("the gate applies");
        node.track_lineage(0, Some(0), &view.with_report(0, newer))
            .await;
        let after = node.replica_lineage_report(None).await["partitions"]["0"].clone();
        assert_eq!(after, before, "announced: {announced}");
        node.peers.heal_node(0).await;
    }
    c.end().await;
}

/// #5109: node 1 is the durable receiver of a hand-off from node 0 and had no
/// recovery tick since. Node 0 reports a newer lineage, which that receiver
/// does not hold: what the newer one gave up is not recorded for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_newer_lineage_does_not_relabel_a_reserved_handoff() {
    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    node.handle_handoff_ack(0, 1, true, Some(0)).await;
    let receiver = node.raft_registry().get(0).expect("a receiver");
    assert!(receiver.has_durable_log());
    let follows =
        || crate::raft::named_leader(&receiver.raft.metrics().borrow_watched()) == Some(0);
    assert!(eventually(follows).await, "node 0 sends it the copy");
    // No announcement named the lineage that the incumbent hands over.
    node.promotion_epoch.lock().expect("register").remove(&0);
    let told = c.reported_loss(1).await;
    assert_ne!(told, GaveUp::Lost(9));

    let newer = serde_json::json!({"partitions": {"0": {
        "leads": true,
        "history": {"epoch": 9, "term": 1, "entries": 3},
        "caught_up": true,
        "gave_up": {"Lost": 9},
    }}});
    node.peers.fail_node(0).await;
    let view = node.lineage_view().await.expect("the gate applies");
    node.track_lineage(0, Some(0), &view.with_report(0, newer))
        .await;
    assert_eq!(c.reported_loss(1).await, told);
    assert!(node.stamp_transferred_epoch(0, &receiver), "stamped");
    let dir = node.raft_member_dir(0).expect("dir");
    let (epoch, loss) = crate::self_promotion::recorded(&dir).expect("readable");
    assert_eq!(epoch, Some(2), "the reserved epoch");
    assert_ne!(loss, GaveUp::Lost(9), "another lineage's loss");
    drop(receiver);
    c.end().await;
}

/// #5109: node 1 holds what node 0 handed it so far, and reserves a hand-off
/// at an epoch node 0 does not lead at, so nobody vouches for that copy. Its
/// member stops before the hand-off replaces it, and the recovery builds an
/// empty receiver in the same directory: the copy there was marked, so it is
/// set aside and not deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_after_a_reserved_handoff_keeps_the_marked_copy() {
    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    node.handle_handoff_ack(0, 1, true, Some(0)).await;
    let whole = || progress(node) == progress(&c.nodes[0]);
    assert!(eventually(whole).await, "node 0 sends it the copy");
    let dir = node.raft_member_dir(0).expect("dir");

    assert!(node.keep_copy_before_handoff(0, Some(0), 7).await);
    assert!(dir.with_extension("keep.json").exists(), "it is marked");
    node.reserve_handoff_epoch(0, 8, Some(0)).expect("reserved");
    let receiver = node.raft_registry().get(0).expect("a receiver");
    receiver.raft.shutdown().await.expect("stopped");
    drop(receiver);
    assert!(node.recover_shutdown_partition(0).await, "recovered");
    let receiver = node.raft_registry().get(0).expect("a receiver");
    assert!(receiver.has_durable_log(), "built in the same directory");
    drop(receiver);
    let kept = std::fs::read_dir(dir.parent().expect("raft"))
        .expect("listing")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("p0.diverged-"))
        .count();
    assert_eq!(kept, 1);
    c.end().await;
}

/// #5109: the member that a hand-off from node 0 built stops, and its copy is
/// not marked. The recovery deletes it only if node 0 says that its lineage
/// carries it. When node 0 leads another lineage by now, the copy is set aside.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_deletes_a_copy_only_if_its_leader_vouches_for_it() {
    for moved_on in [false, true] {
        let c = Cluster::boot().await;
        let node = &c.nodes[1];
        node.handle_handoff_ack(0, 1, true, Some(0)).await;
        let whole = || progress(node) == progress(&c.nodes[0]);
        assert!(eventually(whole).await, "node 0 sends it the copy");
        let dir = node.raft_member_dir(0).expect("dir");
        assert!(!dir.with_extension("keep.json").exists(), "not marked");
        // The leader vouched at the hand-off: only what it says now counts.
        let receiver = node.raft_registry().get(0).expect("a receiver");
        receiver.raft.shutdown().await.expect("stopped");
        drop(receiver);
        if moved_on {
            let mut register = c.nodes[0].promotion_epoch.lock().expect("register");
            register.insert(0, (9, 0));
        }
        assert!(node.recover_shutdown_partition(0).await, "recovered");
        let kept = std::fs::read_dir(dir.parent().expect("raft"))
            .expect("listing")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with("p0.diverged-"))
            .count();
        assert_eq!(kept, usize::from(moved_on), "moved_on: {moved_on}");
        c.end().await;
    }
}

/// #5109: the member that a hand-off from node 0 built stops after node 2's
/// lineage was announced, whose installation failed before node 2 was asked.
/// Node 0 still vouches for its own lineage, which is not the one that the
/// recovery installs: the copy is set aside.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_recovery_does_not_take_the_former_leaders_word() {
    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    node.handle_handoff_ack(0, 1, true, Some(0)).await;
    let whole = || progress(node) == progress(&c.nodes[0]);
    assert!(eventually(whole).await, "node 0 sends it the copy");
    let dir = node.raft_member_dir(0).expect("dir");
    let receiver = node.raft_registry().get(0).expect("a receiver");
    receiver.raft.shutdown().await.expect("stopped");
    assert_eq!(
        crate::raft::named_leader(&receiver.raft.metrics().borrow_watched()),
        Some(0),
        "it still names its former leader"
    );
    drop(receiver);
    let register = &node.promotion_epoch;
    register.lock().expect("register").insert(0, (9, 2));
    let pending = &node.promotion_adoption_pending;
    pending.lock().expect("pending").insert(0, 1);
    assert!(node.recover_shutdown_partition(0).await, "recovered");
    let kept = std::fs::read_dir(dir.parent().expect("raft"))
        .expect("listing")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().starts_with("p0.diverged-"))
        .count();
    assert_eq!(kept, 1);
    c.end().await;
}

/// #5109: node 0 vouches for the copy of node 1. That says nothing about the
/// lineage of another leader at the same epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_leaders_word_does_not_count_for_another_one_at_the_same_epoch() {
    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    node.handle_handoff_ack(0, 1, true, Some(0)).await;
    let whole = || progress(node) == progress(&c.nodes[0]);
    assert!(eventually(whole).await, "node 0 sends it the copy");
    let mark = node
        .raft_member_dir(0)
        .expect("dir")
        .with_extension("keep.json");
    assert!(node.learn_what_was_given_up(0, 0, 1).await.is_some());
    assert!(node.mark_newer_copy_kept(0, (1, 0), 1));
    assert!(!mark.exists(), "node 0 vouches for it");
    assert!(node.mark_newer_copy_kept(0, (1, 2), 1));
    assert!(mark.exists(), "node 2 was not asked");
    c.end().await;
}

/// #5109: node 1 received nothing yet when it asks, and nobody can say what
/// the lineage gave up. Entries arrive before the copy is looked at again: the
/// answer is not one about them, so the copy is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_answer_about_an_empty_copy_does_not_cover_what_arrives_later() {
    let c = Cluster::boot().await;
    let node = &c.nodes[1];
    c.cut(1, Some(0));
    node.handle_handoff_ack(0, 1, true, Some(0)).await;
    assert_eq!(progress(node), (None, None), "it holds nothing");
    // Node 0 does not lead at epoch 7, so it cannot vouch for that lineage.
    let told = node.learn_what_was_given_up(0, 0, 7).await;
    assert_eq!(told, Some(GaveUp::Unknown));
    c.cut(1, None);
    let whole = || progress(node) == progress(&c.nodes[0]);
    assert!(eventually(whole).await, "node 0 sends it the copy");
    assert!(node.mark_newer_copy_kept(0, (7, 0), 7));
    let dir = node.raft_member_dir(0).expect("dir");
    assert!(dir.with_extension("keep.json").exists(), "it is marked");
    c.end().await;
}

/// A fresh owner wrote before a recovery tick noted it, then another node's
/// lineage is announced or handed over: its copy does not count as empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_copy_written_since_boot_is_kept_before_any_tick() {
    let c = Cluster::boot().await;
    let node = &c.nodes[0];
    let dir = node.raft_member_dir(0).expect("dir");
    let entries = progress(node).0.expect("entries") + 1;

    node.received_onto_an_empty_disk(0);
    assert!(node.keep_copy_before_handoff(0, Some(1), 7).await);
    let mark = dir.with_extension("keep.json");
    assert!(mark.exists(), "the hand-off marks it");
    std::fs::remove_file(&mark).expect("unmarked");

    // Node 1 does not lead at epoch 9, so it cannot vouch for that lineage.
    node.received_onto_an_empty_disk(0);
    assert!(node.handle_promotion(0, 9, 1).await, "adopted");
    c.assert_owner_kept(entries);
    c.end().await;
}

/// The leader did not say what its lineage gave up, and is lost before it does:
/// the follower that takes over does not claim that it was nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_takeover_from_a_leader_that_did_not_say_counts_as_a_loss() {
    let mut c = Cluster::boot().await;
    c.stop(0).await;
    c.nodes[1].follow_loss(0, GaveUp::Unknown);
    c.wait_leads(1, &[1, 2]).await;
    assert!(
        eventually(|| matches!(c.stored_loss(1), GaveUp::Lost(_))).await,
        "{:?}",
        c.stored_loss(1)
    );
    c.end().await;
}

/// An owner that lost its disk leads from nothing with the override while both
/// replicas are silent. It forms no new lineage, but records the loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_empty_owner_that_leads_with_the_override_records_the_loss() {
    let mut c = Cluster::boot().await;
    for n in [0, 1, 2] {
        c.stop(n).await;
    }
    std::fs::remove_dir_all(c.roots[0].path().join("raft")).expect("an emptied disk");
    let node = &c.nodes[0];
    node.raft_registry().remove_for_test(0);
    node.promotion_epoch.lock().expect("register").remove(&0);
    node.restart_lineage_gate();
    node.rebuild_depth_probe.lead_from_empty.store(true, SeqCst);
    node.read_lineages_at_boot(|_| false).await;
    node.settle_lineage_peers();
    c.states[0] = RecoveryState::default();
    c.wait_leads(0, &[0]).await;
    let loss = c.stored_loss(0);
    assert!(matches!(loss, GaveUp::Lost(_)), "{loss:?}");
    assert_eq!(c.reported_loss(0).await, loss);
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
