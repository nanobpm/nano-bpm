//! #3133: end-to-end ordering and admission safety of identity replication
//! (#2803) across real Raft groups, beyond the engine-core kernel tests:
//!
//! - a **mixed-version partition-0 leader failover**: an old-binary leader
//!   commits unstamped identity changes, fails, and an upgraded successor
//!   stamps the following ones; the old leader's delayed deliveries (an
//!   unstamped delta, revision-0 and older stamped seeds) then reach another
//!   partition's group and must not rewind it;
//! - a **snapshot-only recovery**: a replica that never saw the identity log
//!   (it was compacted) is rebuilt from the leader's snapshot alone, and must
//!   reject the same stale deliveries exactly as the leader does, i.e. the
//!   revision watermark and tombstones survive the snapshot.
use nanobpmn_engine_core::identity::{IdentityCommand, IdentityInitialization, IdentityState};

use super::*;

/// #3133 review: `propose` returns an engine rejection as an empty event
/// list, so a setup step that the engine refused (e.g. bob never created)
/// would let the stale-delivery assertions pass vacuously. Every proposal in
/// this module goes through `propose_ok`, which fails on any engine error.
trait ProposeOk {
    async fn propose_ok(&self, command: Command, now: u64) -> anyhow::Result<Vec<Event>>;
}

impl ProposeOk for RaftPartition {
    async fn propose_ok(&self, command: Command, now: u64) -> anyhow::Result<Vec<Event>> {
        let item = self
            .propose_result(command, now)
            .await
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        match item.error {
            Some((status, message)) => {
                anyhow::bail!("engine rejected the proposal: {status} {message}")
            }
            None => Ok(item.events),
        }
    }
}

/// Boots `voters` in-process members of `partition` over `cluster`, with
/// node ids `first..first + voters`, and elects node `first`.
async fn boot_group(
    cluster: &crate::raft_net::LocalCluster,
    partition: u64,
    voters: u64,
) -> (Vec<RaftPartition>, Vec<DeepthiHandle>) {
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (mut parts, mut engines) = (Vec::new(), Vec::new());
    for id in 0..voters {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(partition), 0, None);
        let p = RaftPartition::bootstrap_member(
            id,
            partition,
            engine.clone(),
            transport.clone(),
            None,
            false,
        )
        .await
        .expect("boot member");
        cluster.register(partition, id, p.raft.clone());
        parts.push(p);
        engines.push(engine);
    }
    let mut members = BTreeMap::new();
    for id in 0..voters {
        members.insert(id, BasicNode::new(format!("local-{id}")));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || parts[0]
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "node 0 should win the initial election of partition {partition}"
    );
    (parts, engines)
}

/// An identity command as the partition-0 owner proposes it; `stamp` is the
/// owner's `identity_stamp_decision` (false on a binary predating #2803).
fn identity(command: IdentityCommand, stamp: bool) -> Command {
    Command::Identity {
        command,
        local_users_enabled: false,
        stamp_revisions: stamp,
    }
}

fn create_user(name: &str) -> IdentityCommand {
    IdentityCommand::CreateUser {
        username: name.into(),
        name: format!("{name} name"),
        email: format!("{name}@example.com"),
        password_hash: "$argon2id$v=19$m=19456,t=2,p=1$c2FsdA$aGFzaA".into(),
    }
}

/// The install that copies partition-0 events to another partition.
fn install(events: Vec<Event>) -> Command {
    Command::InstallDeployment {
        events,
        stage: Default::default(),
        fragment: None,
    }
}

/// Partition 0's whole identity state as the seed records the startup seed
/// and the non-Raft pump deliver (the server's `identity_sync_events`).
async fn seed_of(engine: &DeepthiHandle) -> Vec<Event> {
    engine
        .with(|j| {
            j.engine()
                .state()
                .identity
                .sync_records()
                .into_iter()
                .map(|record| Event::IdentityChanged {
                    record,
                    revision: 0,
                })
                .collect()
        })
        .await
}

async fn identity_of(engine: &DeepthiHandle) -> IdentityState {
    engine
        .with(|j| j.engine().state().identity.replicated())
        .await
}

/// Waits until every part applied `leader`'s last log entry.
async fn settle(leader: &RaftPartition, parts: &[&RaftPartition]) {
    let idx = last_log_index(leader);
    for p in parts {
        assert!(applied_at_least(p, idx).await, "every replica applies");
    }
}

fn revisions(events: &[Event]) -> Vec<u64> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::IdentityChanged { revision, .. } => Some(*revision),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_version_partition_zero_failover_never_rewinds_identity() {
    let cluster = crate::raft_net::LocalCluster::default();
    let (p0, p0_engines) = boot_group(&cluster, 0, 3).await;
    let (p1, p1_engines) = boot_group(&cluster, 1, 3).await;

    // Old-binary leader (node 0): a peer predates revisions, so it commits
    // unstamped changes, and distributes them to partition 1.
    let init = p0[0]
        .propose_ok(
            identity(
                IdentityCommand::Initialize(IdentityInitialization::default()),
                false,
            ),
            1_000,
        )
        .await
        .expect("initialize");
    let bob = p0[0]
        .propose_ok(identity(create_user("bob"), false), 1_001)
        .await
        .expect("create bob");
    assert!(
        revisions(&bob).iter().all(|r| *r == 0),
        "unstamped: {bob:?}"
    );
    p1[0].propose_ok(install(init), 1_002).await.expect("copy");
    p1[0]
        .propose_ok(install(bob.clone()), 1_003)
        .await
        .expect("copy");
    // The old leader captured a seed (revision 0, holding bob) it will
    // retry later, outside any ordering with the successor's deliveries.
    let unstamped_seed = seed_of(&p0_engines[0]).await;

    // Failover: the old leader dies; an upgraded member takes over.
    p0[0].raft.shutdown().await.ok();
    assert!(
        wait_until(10_000, || {
            let l = p0[1].raft.metrics().borrow_watched().current_leader;
            l == Some(1) || l == Some(2)
        })
        .await,
        "a surviving member is elected"
    );
    let leader_id = p0[1]
        .raft
        .metrics()
        .borrow_watched()
        .current_leader
        .expect("leader");
    let leader = &p0[leader_id as usize];
    let leader_engine = &p0_engines[leader_id as usize];

    // The upgraded leader stamps every change from now on.
    let carol = leader
        .propose_ok(identity(create_user("carol"), true), 2_000)
        .await
        .expect("create carol");
    assert!(revisions(&carol).iter().all(|r| *r > 0), "{carol:?}");
    let stamped_seed = seed_of(leader_engine).await;
    let deleted = leader
        .propose_ok(
            identity(
                IdentityCommand::DeleteUser {
                    username: "bob".into(),
                },
                true,
            ),
            2_001,
        )
        .await
        .expect("delete bob");
    let (before, after) = (revisions(&carol), revisions(&deleted));
    assert!(
        after.iter().all(|a| before.iter().all(|b| a > b)),
        "revisions keep rising across the failover: {before:?} then {after:?}"
    );
    p1[0]
        .propose_ok(install(carol.clone()), 2_002)
        .await
        .expect("copy");
    p1[0]
        .propose_ok(install(deleted), 2_003)
        .await
        .expect("copy");

    // Delayed deliveries from the deposed leader and retried seeds, in the
    // worst order: each must be admitted as stale (or idempotent), never
    // restore bob.
    for stale in [unstamped_seed, bob, stamped_seed, carol] {
        p1[0]
            .propose_ok(install(stale), 3_000)
            .await
            .expect("deliver");
    }
    settle(&p1[0], &[&p1[0], &p1[1], &p1[2]]).await;
    settle(leader, &[&p0[1], &p0[2]]).await;

    let authority = identity_of(leader_engine).await;
    assert!(!authority.users.contains_key("bob"));
    assert!(authority.users.contains_key("carol"));
    assert!(authority.revision > 0);
    for e in [&p0_engines[1], &p0_engines[2]] {
        assert_eq!(identity_of(e).await, authority, "partition-0 replicas");
    }
    for e in &p1_engines {
        assert_eq!(
            identity_of(e).await,
            authority,
            "every partition-1 replica converges on partition 0, no rewind"
        );
    }
    for p in p0.iter().skip(1).chain(p1.iter()) {
        p.raft.shutdown().await.ok();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_only_recovery_keeps_identity_admission() {
    let cluster = crate::raft_net::LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (p0, p0_engines) = boot_group(&cluster, 0, 1).await;
    let (p1, p1_engines) = boot_group(&cluster, 1, 1).await;
    let owner = &p0[0];
    let target = &p1[0];

    let mut copies = Vec::new();
    for (n, command) in [
        IdentityCommand::Initialize(IdentityInitialization::default()),
        create_user("bob"),
    ]
    .into_iter()
    .enumerate()
    {
        let events = owner
            .propose_ok(identity(command, true), 1_000 + n as u64)
            .await
            .expect("identity");
        target
            .propose_ok(install(events.clone()), 1_100 + n as u64)
            .await
            .expect("copy");
        copies.push(events);
    }
    let bob = copies.pop().expect("bob");
    let stale_seed = seed_of(&p0_engines[0]).await;
    let deleted = owner
        .propose_ok(
            identity(
                IdentityCommand::DeleteUser {
                    username: "bob".into(),
                },
                true,
            ),
            1_200,
        )
        .await
        .expect("delete bob");
    target
        .propose_ok(install(deleted), 1_201)
        .await
        .expect("copy");

    // Compact partition 1 so the identity log is gone: a new replica can
    // only learn identity (and its revision watermark) from the snapshot.
    // Use the index the compaction reports: the Raft metrics snapshot may
    // not yet publish the last applied entry (OpenRaft answers the write
    // before flushing metrics), so reading it here would race.
    let applied = target.compact_to_applied(5_000).await.expect("compact");
    let fresh_engine = DeepthiHandle::spawn(Journal::in_memory_partition(1), 0, None);
    let fresh = RaftPartition::bootstrap_member(1, 1, fresh_engine.clone(), transport, None, true)
        .await
        .expect("boot replica");
    cluster.register(1, 1, fresh.raft.clone());
    target
        .add_learner(1, BasicNode::new("local-1"))
        .await
        .expect("add learner");
    assert!(
        wait_until(10_000, || fresh
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|s| s.index >= applied))
        .await,
        "the replica recovers from the snapshot alone"
    );
    assert!(applied_at_least(&fresh, applied).await);
    let recovered = identity_of(&fresh_engine).await;
    assert_eq!(recovered, identity_of(&p1_engines[0]).await);
    assert!(!recovered.users.contains_key("bob"));
    assert!(
        recovered.revision > 0,
        "the revision watermark survives the snapshot"
    );

    // The stale seed and the delayed creation now reach the group: the
    // snapshot-recovered replica must reject them exactly as the leader does.
    target
        .propose_ok(install(stale_seed), 2_000)
        .await
        .expect("stale seed");
    target
        .propose_ok(install(bob), 2_001)
        .await
        .expect("stale delta");
    settle(target, &[target, &fresh]).await;
    let authority = identity_of(&p0_engines[0]).await;
    assert!(!authority.users.contains_key("bob"));
    assert_eq!(identity_of(&p1_engines[0]).await, authority);
    assert_eq!(
        identity_of(&fresh_engine).await,
        authority,
        "the snapshot-recovered replica never resurrects bob"
    );
    for p in [owner, target, &fresh] {
        p.raft.shutdown().await.ok();
    }
}
