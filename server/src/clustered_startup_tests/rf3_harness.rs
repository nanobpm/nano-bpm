//! Shared RF=3 Raft-cluster helpers for the in-process multi-node tests
//! (#2183 signal broadcast, #2224 persisted message-delivery records): leader
//! views, symmetric network cuts / rejoins, leader agreement and an
//! applied-index barrier. One implementation, so the scenarios cannot drift.

use apis::process_instance::GetProcessInstanceResponse;

use super::*;

pub(crate) fn node_id(node: &ServerImpl) -> u32 {
    node.engine.topology().node_id
}

pub(super) fn leader_view(node: &ServerImpl, p: u64) -> Option<u64> {
    node.raft_registry()
        .get(p)
        .and_then(|part| part.raft.metrics().borrow_watched().current_leader)
}

/// Symmetric network cut of `x` from every other node (Raft included). Every
/// node may campaign again, so the survivors can replace a leader that
/// `rf3_transfer_leadership` had pinned (#4549).
pub(crate) async fn cut(nodes: [&ServerImpl; 3], x: usize) {
    for n in nodes {
        for p in 0..3u64 {
            if let Some(part) = n.raft_registry().get(p) {
                part.raft.runtime_config().elect(true);
            }
        }
    }
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.fail_node(x as u32).await;
            nodes[x].peers.fail_node(i as u32).await;
        }
    }
}

/// Heals [`cut`]: `x` rejoins the cluster.
pub(crate) async fn rejoin(nodes: [&ServerImpl; 3], x: usize) {
    for (i, n) in nodes.iter().enumerate() {
        if i != x {
            n.peers.heal_node(x as u32).await;
            nodes[x].peers.heal_node(i as u32).await;
        }
    }
}

/// Cuts every node from every other: no partition has a quorum.
pub(super) async fn lose_quorum(nodes: [&ServerImpl; 3]) {
    for x in 0..3 {
        cut(nodes, x).await;
    }
}

/// The node of `alive` that leads partition `p`: every view names it, and a
/// quorum just confirmed it. Views alone prove nothing (#5306): openraft 0.10
/// keeps naming a leader that lost its quorum, and the next election deposes it.
/// The confirmation also renews the leases of the followers that gave it.
async fn confirmed_leader<'a>(alive: &[&'a ServerImpl], p: u64) -> Option<&'a ServerImpl> {
    let named = leader_view(alive.first()?, p)?;
    let leader = alive.iter().find(|n| u64::from(node_id(n)) == named)?;
    let agreed = || alive.iter().all(|n| leader_view(n, p) == Some(named));
    if !agreed() {
        return None;
    }
    let part = leader.raft_registry().get(p)?;
    let wait = std::time::Duration::from_secs(1);
    let confirmed = tokio::time::timeout(wait, part.read_log_id()).await;
    (matches!(confirmed, Ok(Ok(_))) && agreed()).then_some(*leader)
}

/// Waits for the leader of partition `p` among `alive` ([`confirmed_leader`]).
pub(super) async fn leader_node<'a>(alive: &[&'a ServerImpl], p: u64) -> &'a ServerImpl {
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if let Some(leader) = confirmed_leader(alive, p).await {
            return leader;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let views: Vec<_> = alive
        .iter()
        .map(|n| (node_id(n), leader_view(n, p)))
        .collect();
    panic!("no confirmed leader of p{p}, (node, its view): {views:?}");
}

/// Waits until every partition has a leader among `alive` on which every node
/// of `alive` agrees, and which a quorum confirmed.
pub(crate) async fn await_agreed_leaders(alive: &[&ServerImpl]) {
    for p in 0..3 {
        leader_node(alive, p).await;
    }
}

/// Waits until every node of `alive` applied each partition's log up to its
/// leader's last index. An election on the way changes that index: a new leader
/// may lack the former one's uncommitted entries. The barrier then starts over.
pub(crate) async fn applied_barrier(alive: &[&ServerImpl]) {
    for p in 0..3u64 {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let part = |n: &ServerImpl| n.raft_registry().get(p).expect("hosts the partition");
        let applied = || -> Vec<_> {
            let index = |n: &&ServerImpl| {
                let m = part(n).raft.metrics();
                let applied = m.borrow_watched().last_applied;
                applied.map(|l| l.index)
            };
            alive.iter().map(index).collect()
        };
        'led: loop {
            let leader = part(leader_node(alive, p).await);
            let head = || {
                let m = leader.raft.metrics();
                let m = m.borrow_watched();
                (m.current_term, m.last_log_index)
            };
            let (term, idx) = head();
            while head().0 == term {
                if applied().iter().all(|a| *a >= idx) {
                    break 'led;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "p{p} up to {idx:?}: nodes {:?} applied {:?}",
                    alive.iter().map(|n| node_id(n)).collect::<Vec<_>>(),
                    applied()
                );
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    }
}

pub(crate) async fn shutdown(nodes: [&ServerImpl; 3], handles: Vec<tokio::task::JoinHandle<()>>) {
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

/// #4549: a test that moves leadership to a chosen node goes on to assert
/// what happens under THAT leader. So it must keep the role through a gap in
/// its heartbeats (a loaded machine), which would otherwise depose it between
/// two assertions. A [`cut`] ends that: failover tests still get their election.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transferred_leader_survives_a_heartbeat_gap_until_it_is_cut() {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    // Twice, so that the second target is a node the first transfer pinned.
    rf3_transfer_leadership(nodes, 0, 1).await;
    rf3_transfer_leadership(nodes, 0, 2).await;
    let leader = n2.raft_registry().get(0).expect("node 2 hosts partition 0");
    let term = || leader.raft.metrics().borrow_watched().current_term;
    let led_term = term();

    // Longer than the leader lease plus the longest election timeout.
    leader.raft.runtime_config().heartbeat(false);
    let stalled = std::time::Instant::now();
    while stalled.elapsed() < std::time::Duration::from_secs(4) {
        assert_eq!(
            (nodes.map(|n| leader_view(n, 0)), term()),
            ([Some(2); 3], led_term),
            "leadership moved {:?} into the heartbeat gap",
            stalled.elapsed()
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    leader.raft.runtime_config().heartbeat(true);

    cut(nodes, 2).await;
    await_agreed_leaders(&[&n0, &n1]).await;
    shutdown(nodes, handles).await;
}

/// #4766: the transfer triggers elections from a metrics view, which can be
/// stale: the target may win before its core gets to the trigger. A leader runs
/// a queued election like any other member, so it deposes itself, and once the
/// peers' lease lapses the partition has no live leader for a while. The
/// transfer must not return with such an election still queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_outlasts_an_election_still_queued_on_its_target() {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    assert_transfer_outlasts_a_queued_election(&nodes, 0, 2).await;
    shutdown(nodes, handles).await;
}

/// Transfers partition `p` to node `to` of its `members` while an election is
/// still queued there, and asserts that the leadership stays put afterwards.
pub(crate) async fn assert_transfer_outlasts_a_queued_election(
    members: &[&ServerImpl],
    p: u64,
    to: usize,
) {
    transfer_leadership_among(members, p, to).await;
    let leader = members
        .iter()
        .find(|n| node_id(n) as usize == to)
        .and_then(|n| n.raft_registry().get(p))
        .expect("the target hosts the partition");

    // Hold the target's core, so the election stays queued behind the hold while
    // every member's metrics already agree on the target.
    let (held_tx, held_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let core = leader.clone();
    let hold = tokio::spawn(async move {
        core.raft
            .with_raft_state(move |_| {
                held_tx.send(()).ok();
                release_rx.recv().ok();
            })
            .await
    });
    held_rx.await.expect("the target's core is held");
    leader
        .raft
        .trigger()
        .elect(false)
        .await
        .expect("queue election");
    let release = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        release_tx.send(()).ok();
    });
    transfer_leadership_among(members, p, to).await;

    let term = || leader.raft.metrics().borrow_watched().current_term;
    let led_term = term();
    let returned = std::time::Instant::now();
    while returned.elapsed() < std::time::Duration::from_secs(4) {
        let views: Vec<_> = members.iter().map(|n| leader_view(n, p)).collect();
        assert_eq!(
            (views, term()),
            (vec![Some(to as u64); members.len()], led_term),
            "leadership moved {:?} after the transfer returned",
            returned.elapsed()
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    release.await.expect("release task");
    hold.await
        .expect("hold task")
        .expect("the target's core lives");
}

/// A target that misses a committed entry can win no election. When the group
/// has no leader either, nobody is left to send it that entry, so the transfer
/// must first let a member that has the entry lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_to_a_lagging_target_converges_without_a_leader() {
    const P: u64 = 0;
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    let part = |n: &ServerImpl| n.raft_registry().get(P).expect("hosted");
    let last_log = |n: &ServerImpl| part(n).raft.metrics().borrow_watched().last_log_index;
    rf3_transfer_leadership(nodes, P, 0).await;
    applied_barrier(&nodes).await;

    // Node 1 misses an entry that the other two commit.
    n0.peers.fail_node(1).await;
    let (_, commit) = n0
        .propose_partition_command(
            nanobpmn_engine_core::compose_key(P, 0),
            nanobpmn_engine_core::Command::create_instance("intake"),
            false,
        )
        .await
        .expect("nodes 0 and 2 are a quorum");
    commit.wait().await;

    // Every member stands in vain, so the group has no leader.
    for x in 0..3 {
        cut(nodes, x).await;
    }
    stand_in_vain(&nodes, P).await;
    assert!(last_log(&n1) < last_log(&n0), "node 1 lags");

    for x in 0..3 {
        rejoin(nodes, x).await;
    }
    rf3_transfer_leadership(nodes, P, 1).await;
    // The cuts disrupted every partition, not only the one transferred.
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    shutdown(nodes, handles).await;
}

/// Takes the leader from each of the cut-off `members` of partition `p`, as the
/// vote of a candidate that then wins no election does, and lets none of them
/// campaign. An election of their own would not do it: openraft 0.10 keeps a
/// leader that lost its quorum, and a follower's failed pre-vote keeps its vote.
async fn stand_in_vain(members: &[&ServerImpl], p: u64) {
    let part = |n: &ServerImpl| n.raft_registry().get(p).expect("hosted");
    for n in members {
        part(n).raft.runtime_config().elect(false);
    }
    for n in members {
        let candidate = u64::from((node_id(n) + 1) % 3);
        part(n).depose_for_test(candidate).await.expect("no leader");
    }
}

/// #5306: a partition has no leader while it elects one, and a loaded machine
/// can start an election at any time. The barrier waits for the new leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_applied_barrier_waits_out_an_election() {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    lose_quorum(nodes).await;
    for p in 0..3 {
        stand_in_vain(&nodes, p).await;
        assert_eq!(nodes.map(|n| leader_view(n, p)), [None; 3], "p{p}");
    }
    let elect = async {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        // `cut` lets every node campaign again; the last rejoin forms a quorum.
        for x in 0..3 {
            cut(nodes, x).await;
        }
        for x in 0..3 {
            rejoin(nodes, x).await;
        }
    };
    tokio::join!(applied_barrier(&nodes), elect);
    shutdown(nodes, handles).await;
}

/// #5306: openraft 0.10 keeps naming a leader that lost its quorum, on every
/// member. Views that agree are therefore no proof of a leader: right after the
/// network heals, the followers' leases are over and the next election can
/// depose the one they name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaders_are_agreed_only_once_a_quorum_confirms_them() {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    await_agreed_leaders(&nodes).await;
    // Without an election, so that the views keep naming the former leaders.
    for n in nodes {
        for p in 0..3 {
            let part = n.raft_registry().get(p).expect("hosted");
            part.raft.runtime_config().elect(false);
        }
    }
    for (n, peer) in nodes.iter().flat_map(|n| (0..3).map(move |p| (n, p))) {
        if node_id(n) != peer {
            n.peers.fail_node(peer).await;
        }
    }
    let wait = std::time::Duration::from_secs(3);
    let agreed = tokio::time::timeout(wait, await_agreed_leaders(&nodes)).await;
    assert!(agreed.is_err(), "agreed on leaders without a quorum");

    for x in 0..3 {
        rejoin(nodes, x).await;
    }
    await_agreed_leaders(&nodes).await;
    shutdown(nodes, handles).await;
}

/// Voters compare whole log ids: the term of the last entry first, its index
/// only within a term. A deposed leader's unreplicated entries can make its log
/// the longest, yet it wins no vote from members that hold a newer term's
/// entry. The transfer must not wait for that member to lead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_ignores_a_longer_log_from_an_older_term() {
    const P: u64 = 0;
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    let part = |n: &ServerImpl| n.raft_registry().get(P).expect("hosted");
    let last_log = |n: &ServerImpl| part(n).raft.data_metrics().borrow_watched().last_log;
    rf3_transfer_leadership(nodes, P, 2).await;
    applied_barrier(&nodes).await;

    // Cut off, node 2 logs entries that no other member gets: more than the
    // others log while they replace it. It refuses them once its lease has run
    // out, so a machine too slow for that cuts it off again.
    const SUFFIX: u64 = 32;
    loop {
        let start = last_log(&n2).expect("node 2 has a log").index;
        cut(nodes, 2).await;
        for _ in 0..SUFFIX {
            let entry = crate::raft::ReplicatedCommand::new(
                nanobpmn_engine_core::Command::create_instance("intake"),
                now_millis(),
            );
            let batch = crate::raft::ReplicatedBatch::new(vec![entry]);
            let queued = part(&n2).raft.client_write_ff(batch, None).await;
            queued.expect("node 2's core runs");
        }
        // The core handles its queue in order, so it has decided every write.
        let logged = part(&n2)
            .raft
            .with_raft_state(|s| s.log_ids.last().map(|id| id.index))
            .await
            .expect("node 2's core runs");
        if logged >= Some(start + SUFFIX) {
            break;
        }
        rejoin(nodes, 2).await;
        rf3_transfer_leadership(nodes, P, 2).await;
        applied_barrier(&nodes).await;
    }

    // Nodes 0 and 1 replace node 2, which still leads in its own view.
    let survivors = [&n0, &n1];
    await_agreed_leaders(&survivors).await;
    applied_barrier(&survivors).await;
    cut(nodes, 0).await;
    stand_in_vain(&survivors, P).await;
    let newer = last_log(&n1).expect("node 1 has a log");
    assert_eq!(last_log(&n0), Some(newer), "nodes 0 and 1 agree");
    stand_in_vain(&[&n2], P).await;
    let longer = last_log(&n2).expect("node 2 has a log");
    assert!(
        longer.index > newer.index && longer < newer,
        "node 2's log is longer but older: {longer} against {newer}"
    );

    for x in 0..3 {
        rejoin(nodes, x).await;
    }
    rf3_transfer_leadership(nodes, P, 1).await;
    await_agreed_leaders(&nodes).await;
    applied_barrier(&nodes).await;
    shutdown(nodes, handles).await;
}

/// How long [`settle`] waits for a partition's leader to confirm a read index.
/// A fence that stays unavailable longer than this is a product defect.
const READ_FENCE_SETTLE_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// Repeats `attempt` while its answer is `unconfirmed`, and returns the last
/// answer once it is not, or once [`READ_FENCE_SETTLE_BOUND`] has passed.
/// No attempt starts after the bound.
///
/// Every node naming the same leader does not prove that this leader can
/// confirm a read index (#4720): it asks a quorum ONCE, within one heartbeat
/// interval, so a loaded machine can miss that single round trip. The read is
/// then answered with the documented retryable 503, which a client repeats and
/// a test must too. Assert on the returned answer, so that a refusal which
/// outlives the bound still fails the test.
pub(super) async fn settle<T>(
    attempt: impl AsyncFnMut() -> T,
    unconfirmed: impl Fn(&T) -> bool,
) -> T {
    settle_within(READ_FENCE_SETTLE_BOUND, attempt, unconfirmed).await
}

async fn settle_within<T>(
    bound: std::time::Duration,
    mut attempt: impl AsyncFnMut() -> T,
    unconfirmed: impl Fn(&T) -> bool,
) -> T {
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let answer = attempt().await;
        if !unconfirmed(&answer) {
            return answer;
        }
        // Checked after the backoff, so that no retry starts past the bound.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        if tokio::time::Instant::now() >= deadline {
            return answer;
        }
    }
}

/// The backoff never carries a retry past the bound: a recovery that only an
/// expired attempt could see is reported as the last refusal.
#[tokio::test(start_paused = true)]
async fn settle_starts_no_attempt_after_its_bound() {
    let bound = std::time::Duration::from_millis(30);
    let start = tokio::time::Instant::now();
    let mut attempts = Vec::new();
    let recovered = settle_within(
        bound,
        async || {
            attempts.push(start.elapsed());
            start.elapsed() >= bound
        },
        |recovered| !recovered,
    )
    .await;
    assert!(!recovered, "accepted a recovery outside the bound");
    assert!(attempts.len() > 1, "retried within the bound: {attempts:?}");
    assert!(attempts.iter().all(|at| *at < bound), "{attempts:?}");
}

/// One `getProcessInstance` of `key` on `node`.
async fn instance_read(node: &ServerImpl, key: u64) -> GetProcessInstanceResponse {
    node.get_process_instance_impl(&models::GetProcessInstancePathParams {
        process_instance_key: key.to_string(),
    })
    .await
    .expect("getProcessInstance answers")
}

/// Whether `resp` is the retryable 503 of a read whose fence is unconfirmed.
fn read_unavailable(resp: &GetProcessInstanceResponse) -> bool {
    matches!(
        resp,
        GetProcessInstanceResponse::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(pd)
            if pd.status == 503
    )
}

/// [`instance_read`], past an unconfirmed read fence ([`settle`]).
pub(super) async fn settled_instance_read(
    node: &ServerImpl,
    key: u64,
) -> GetProcessInstanceResponse {
    settle(async || instance_read(node, key).await, read_unavailable).await
}

/// `node`'s owned-partition fence, past a leader that could not confirm its
/// read index ([`settle`]). Every other refusal (a changed lineage, a lagging
/// apply) is a decision of the fence and is returned at once.
pub(super) async fn settled_owned_fence(node: &ServerImpl) -> Result<(), (u16, String)> {
    settle(
        async || {
            node.owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT)
                .await
        },
        fence_unconfirmed,
    )
    .await
}

fn fence_unconfirmed(fence: &Result<(), (u16, String)>) -> bool {
    matches!(fence, Err((503, why)) if why.contains("cannot confirm a leader-applied position"))
}

/// #4720: after a leadership transfer every node can name the new leader while
/// that leader cannot confirm a read index, so the owner answers a by-key read
/// of an ACTIVE instance with a retryable 503. Holds that state open by cutting
/// only the leader's OUTBOUND links (no peer may campaign, so all keep naming
/// it), which a single read right after the transfer does not survive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_settles_once_an_agreed_leader_can_confirm_its_read_index() {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_with(false, false, None, None, Vec::new()).await;
    let nodes = [&n0, &n1, &n2];
    let (key, _c) = n0
        .create_for_stream(Some("intake".into()), None, Default::default())
        .await
        .expect("raft-routed create commits via quorum");
    assert_eq!(nanobpmn_engine_core::partition_of(key), 0);
    rf3_transfer_leadership(nodes, 0, 1).await;
    // The read is served first, so that only the cut below can refuse it.
    let served = settled_instance_read(&n0, key).await;
    assert!(!read_unavailable(&served), "{served:?}");

    for follower in [0, 2] {
        n1.peers.fail_node(follower).await;
    }
    let refused = instance_read(&n0, key).await;
    assert!(read_unavailable(&refused), "{refused:?}");
    let fence = n0
        .owned_partitions_raft_fence(DELETE_HISTORY_PROJECTION_TIMEOUT)
        .await;
    assert!(fence_unconfirmed(&fence), "{fence:?}");
    assert_eq!(
        nodes.map(|n| leader_view(n, 0)),
        [Some(1); 3],
        "agreement on the leader does not prove the read fence"
    );
    // A leader that never confirms is still reported, not waited out.
    let outlived = settle_within(
        std::time::Duration::from_millis(200),
        async || instance_read(&n0, key).await,
        read_unavailable,
    )
    .await;
    assert!(read_unavailable(&outlived), "{outlived:?}");

    // The leader reaches its quorum again only after two more refusals.
    let mut attempts = 0;
    let settled = settle(
        async || {
            attempts += 1;
            if attempts == 3 {
                for follower in [0, 2] {
                    n1.peers.heal_node(follower).await;
                }
            }
            instance_read(&n0, key).await
        },
        read_unavailable,
    )
    .await;
    assert!(attempts >= 3, "settled after {attempts} attempts");
    match settled {
        GetProcessInstanceResponse::Status200_TheProcessInstanceIsSuccessfullyReturned(r) => {
            assert_eq!(r.process_instance_key.0, key.to_string());
        }
        other => panic!("the owner must serve the instance again, got {other:?}"),
    }
    assert_eq!(settled_owned_fence(&n0).await, Ok(()));
    shutdown(nodes, handles).await;
}
