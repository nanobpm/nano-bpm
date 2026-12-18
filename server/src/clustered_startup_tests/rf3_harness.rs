//! Shared RF=3 Raft-cluster helpers for the in-process multi-node tests
//! (#2183 signal broadcast, #2224 persisted message-delivery records): leader
//! views, symmetric network cuts / rejoins, leader agreement and an
//! applied-index barrier. One implementation, so the scenarios cannot drift.

use super::*;

pub(super) fn node_id(node: &ServerImpl) -> u32 {
    node.engine.topology().node_id
}

pub(super) fn leader_view(node: &ServerImpl, p: u64) -> Option<u64> {
    node.raft_registry()
        .get(p)
        .and_then(|part| part.raft.metrics().borrow().current_leader)
}

/// Symmetric network cut of `x` from every other node (Raft included).
pub(super) async fn cut(nodes: [&ServerImpl; 3], x: usize) {
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.fail_node(x as u32).await;
            nodes[x].peers.fail_node(i as u32).await;
        }
    }
}

/// Heals [`cut`]: `x` rejoins the cluster.
pub(super) async fn rejoin(nodes: [&ServerImpl; 3], x: usize) {
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.heal_node(x as u32).await;
            nodes[x].peers.heal_node(i as u32).await;
        }
    }
}

/// Waits until every partition has a leader among `alive`, which leads in
/// its own view and on which every node of `alive` agrees.
pub(super) async fn await_agreed_leaders(alive: &[&ServerImpl]) {
    let ids: Vec<u64> = alive.iter().map(|n| node_id(n) as u64).collect();
    let agreed = |p: u64| {
        let Some(l) = leader_view(alive[0], p) else {
            return false;
        };
        ids.contains(&l) && alive.iter().all(|n| leader_view(n, p) == Some(l))
    };
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if (0..3).all(agreed) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let views: Vec<Vec<Option<u64>>> = alive
        .iter()
        .map(|n| (0..3).map(|p| leader_view(n, p)).collect())
        .collect();
    panic!("no agreed leaders among nodes {ids:?}: {views:?}");
}

/// Waits until every node of `alive` applied each partition's log up to its
/// leader's last index.
pub(super) async fn applied_barrier(alive: &[&ServerImpl]) {
    for p in 0..3u64 {
        let leader = leader_view(alive[0], p).expect("partition has a leader");
        let leader_node = alive
            .iter()
            .find(|n| node_id(n) as u64 == leader)
            .expect("leader is alive");
        let idx = leader_node
            .raft_registry()
            .get(p)
            .expect("leader hosts the partition")
            .raft
            .metrics()
            .borrow()
            .last_log_index;
        for n in alive {
            n.raft_registry()
                .get(p)
                .expect("replica hosts the partition")
                .raft
                .wait(Some(std::time::Duration::from_secs(30)))
                .applied_index_at_least(idx, "replica applies the leader's log")
                .await
                .unwrap_or_else(|e| panic!("node {} p{p} up to {idx:?}: {e}", node_id(n)));
        }
    }
}

pub(super) async fn shutdown(nodes: [&ServerImpl; 3], handles: Vec<tokio::task::JoinHandle<()>>) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles {
        h.abort();
    }
}

/// What the leadership-transfer helper does on one poll, given `to`'s own view.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum CampaignStep {
    /// Every node already agrees `to` leads: done.
    Done,
    /// `to` is a follower that does not lead: start a campaign.
    Campaign,
    /// A campaign is in flight (`to` is a Candidate), or `to` already leads and
    /// the others have not caught up yet: wait. Re-triggering a Candidate bumps
    /// its term and restarts the vote, which discards the grants still in
    /// flight; on a loaded runner, where a vote round trip outlasts the poll
    /// interval, that livelocks the election (#3486).
    Wait,
}

/// Pure decision for [`transfer_leadership`].
pub(super) fn campaign_step(
    all_agree: bool,
    to_state: openraft::ServerState,
    to_view: Option<u64>,
    to: u64,
) -> CampaignStep {
    if all_agree {
        return CampaignStep::Done;
    }
    match to_state {
        openraft::ServerState::Candidate => CampaignStep::Wait,
        openraft::ServerState::Leader if to_view == Some(to) => CampaignStep::Wait,
        openraft::ServerState::Follower => CampaignStep::Campaign,
        // Learner / Shutdown / a Leader view not yet settled: nothing to trigger.
        _ => CampaignStep::Wait,
    }
}

/// Moves partition `p`'s leadership to `nodes[to]` (an up-to-date follower
/// calls an election) and waits until every node agrees. The only place the
/// clustered tests trigger an election, so no scenario can re-trigger a
/// campaign that is still in flight (see [`CampaignStep::Wait`]).
pub(super) async fn transfer_leadership(nodes: &[&ServerImpl], p: u64, to: usize) {
    let target = to as u64;
    // Catch `to` up to the incumbent's log first. A target behind a quorum
    // commit has a log both up-to-date peers reject; if its higher term then
    // deposes the incumbent while their elections are paused, no leader is
    // left to catch it up and the transfer times out.
    wait_target_caught_up(nodes, p, to).await;
    // A live leader's heartbeats keep refreshing the followers' leader lease,
    // so they reject `to`'s votes and it stays a Candidate. Pause heartbeats
    // on every other replica for the transfer, and restore them after. Their
    // automatic elections are paused too, so no competing campaign (whose
    // winner would also send no heartbeats) can interrupt `to`'s.
    set_heartbeats(nodes, p, to, false);
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        let all_agree = nodes.iter().all(|n| leader_view(n, p) == Some(target));
        let Some(part) = nodes[to].raft_registry().get(p) else {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            continue;
        };
        // Read through the Raft API channel, not the metrics watch: that
        // channel is FIFO with the queued `elect()`, so a poll after a trigger
        // observes the Candidate state instead of a stale `Follower` while the
        // vote is still being persisted. A Fatal read waits, never triggers.
        let Ok(state) = part.raft.with_raft_state(|st| st.server_state).await else {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            continue;
        };
        match campaign_step(all_agree, state, leader_view(nodes[to], p), target) {
            CampaignStep::Done => {
                set_heartbeats(nodes, p, to, true);
                return;
            }
            CampaignStep::Campaign => {
                part.raft.trigger().elect().await.ok();
            }
            CampaignStep::Wait => {}
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    set_heartbeats(nodes, p, to, true);
    let views: Vec<Option<u64>> = nodes.iter().map(|n| leader_view(n, p)).collect();
    panic!("node {to} never became the agreed leader of partition {p}: views {views:?}");
}

/// Waits until `nodes[to]` has the current leader's last log index for `p`.
async fn wait_target_caught_up(nodes: &[&ServerImpl], p: u64, to: usize) {
    let Some(leader) = nodes.iter().find_map(|n| leader_view(n, p)) else {
        return;
    };
    let Some(leader_node) = nodes.iter().find(|n| node_id(n) as u64 == leader) else {
        return;
    };
    let Some(idx) = leader_node
        .raft_registry()
        .get(p)
        .and_then(|part| part.raft.metrics().borrow().last_log_index)
    else {
        return;
    };
    nodes[to]
        .raft_registry()
        .get(p)
        .expect("target hosts the partition")
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .applied_index_at_least(Some(idx), "transfer target catches up")
        .await
        .unwrap_or_else(|e| panic!("node {to} p{p} never caught up to {idx}: {e}"));
}

/// Enables or disables heartbeats and automatic elections for partition `p`
/// on every replica but `to`.
fn set_heartbeats(nodes: &[&ServerImpl], p: u64, to: usize, enabled: bool) {
    for (i, n) in nodes.iter().enumerate() {
        if i == to {
            continue;
        }
        if let Some(part) = n.raft_registry().get(p) {
            part.raft.runtime_config().heartbeat(enabled);
            part.raft.runtime_config().elect(enabled);
        }
    }
}

#[test]
fn campaign_step_never_retriggers_an_in_flight_campaign() {
    use openraft::ServerState as S;
    // #3486: the old loops re-triggered whenever `to` did not see itself lead,
    // which includes every poll while it is a Candidate.
    assert_eq!(
        campaign_step(false, S::Candidate, None, 1),
        CampaignStep::Wait
    );
    assert_eq!(
        campaign_step(false, S::Leader, Some(1), 1),
        CampaignStep::Wait
    );
    assert_eq!(
        campaign_step(false, S::Follower, Some(0), 1),
        CampaignStep::Campaign
    );
    assert_eq!(
        campaign_step(false, S::Follower, None, 1),
        CampaignStep::Campaign
    );
    assert_eq!(
        campaign_step(true, S::Leader, Some(1), 1),
        CampaignStep::Done
    );
}

#[test]
fn only_the_harness_triggers_elections_in_clustered_tests() {
    // Defect-class guard (#3486): a hand-rolled `trigger().elect()` poll loop
    // re-triggers in-flight campaigns. Every clustered test must go through
    // `transfer_leadership`.
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/clustered_startup_tests");
    let needle = ["trigger()", ".elect()"].concat();
    let mut offenders = Vec::new();
    for entry in std::fs::read_dir(&dir).expect("read test dir") {
        let path = entry.expect("dir entry").path();
        if path.file_name().is_some_and(|n| n == "rf3_harness.rs") {
            continue;
        }
        let src = std::fs::read_to_string(&path).expect("read test source");
        if src.contains(&needle) {
            offenders.push(path.display().to_string());
        }
    }
    assert!(
        offenders.is_empty(),
        "use rf3_harness::transfer_leadership in {offenders:?}"
    );
}

#[test]
fn transfer_leadership_reads_state_after_queued_elections() {
    // #3486 review: the metrics watch lags a queued `elect()`, so a poll may
    // see `Follower` mid-campaign and re-trigger. The state must be read via
    // the FIFO API channel (`with_raft_state`).
    let src = include_str!("rf3_harness.rs");
    let start = src
        .find("pub(super) async fn transfer_leadership")
        .expect("helper exists");
    let body = &src[start..];
    let body = &body[..body.find("\n}\n").expect("helper end")];
    assert!(
        body.contains("with_raft_state"),
        "read state via with_raft_state"
    );
    // Review of #3486: the target must catch up before peers pause elections.
    let catch_up = body
        .find("wait_target_caught_up(")
        .expect("waits for catch-up");
    let pause = body.find("set_heartbeats(").expect("pauses peers");
    assert!(catch_up < pause, "catch up before pausing peers");
    assert!(
        body.contains("with_raft_state"),
        "read state via with_raft_state"
    );
    assert!(
        !body.contains(["metrics()", ".borrow().state"].concat().as_str()),
        "no metrics-watch state read"
    );
    // #3486 review: non-target replicas must not campaign during a transfer.
    // Scope the search to the `set_heartbeats` body so this test's own
    // literal cannot satisfy it.
    let hb = &src[src
        .find("fn set_heartbeats(")
        .expect("set_heartbeats exists")..];
    let hb = &hb[..hb.find("\n}\n").expect("set_heartbeats end")];
    assert!(
        hb.contains("runtime_config().elect(enabled)"),
        "pause non-target automatic elections"
    );
}
