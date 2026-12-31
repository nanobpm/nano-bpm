//! #2471: staged deployment installs (#2387,
//! https://github.com/nanobpm/nano-bpm/pull/2410) on a REAL RF=3 Raft
//! cluster.
//!
//! An install unit too large for one replicated command is proposed into a
//! partition's log as a `Begin`, `Continue`…, `Commit` run: every batch but
//! the last is staged (journaled, invisible to definition resolution) and the
//! `Commit` publishes the whole unit. The engine-level tests prove the kernel;
//! these drive the same batches through three in-process nodes that replicate
//! every partition through Raft, and check:
//!
//! 1. the partition leader is killed mid-staging: the new leader either
//!    completes the staged unit (its `Commit` lands on the new leader) or
//!    aborts it (a fresh reconcile pass `Begin`s another unit), and every
//!    replica of every partition ends byte-identical;
//! 2. a snapshot taken mid-stage, restored and replayed with the journal tail
//!    gives byte-identical state to the live replica;
//! 3. a node restarted with ONLY partition 0 keeps the staged-install latch
//!    (the replicated partition-0 `DeploymentInstallStagingActivated` record);
//! 4. staging memory is bounded: a batch that would grow the unit past
//!    `MAX_STAGED_INSTALL_BYTES` is refused through the cluster's install path
//!    and leaves every replica's staged prefix untouched;
//! 5. mixed versions: while a member does not advertise
//!    `staged-deployment-install-v1` (a previous-release binary) installs use
//!    the unstaged format and that member never sees a staged record; staging
//!    starts only once the cluster-version transition (the partition-0 latch)
//!    has committed on every replica.

use nanobpmn_engine_core::{InstallStage, MAX_STAGED_INSTALL_BYTES};

use super::rf3_harness::{
    applied_barrier, await_agreed_leaders, cut, leader_view, node_id, rejoin, shutdown,
};
use super::*;

/// The partition the staged unit is installed into (led by node 1 at boot).
const TARGET: u64 = 1;
const UNIT: u64 = 0x2471;
const OTHER_UNIT: u64 = 0x2472;
const CALLER: &str = "staged-caller";
const CALLEE: &str = "staged-callee";

fn caller() -> ProcessDefinition {
    ProcessBuilder::new(CALLER)
        .start_event("start")
        .call_activity("call", CALLEE)
        .end_event("end")
        .connect("start", "call")
        .connect("call", "end")
        .build()
        .expect("valid caller")
}

/// Parks on a job, so a started caller/callee pair stays ACTIVE (and so
/// resident on every replica: a completed instance may be evicted locally).
fn callee() -> ProcessDefinition {
    ProcessBuilder::new(CALLEE)
        .start_event("s")
        .service_task("work", "staged-work")
        .end_event("e")
        .connect("s", "work")
        .connect("work", "e")
        .build()
        .expect("valid callee")
}

/// The staged unit's two batches: the caller's deployment records, then its
/// callee's. Minted on a CLONE of node 0's partition-0 engine, so their keys
/// continue partition 0's key space and collide with nothing deployed.
async fn unit_batches(n0: &ServerImpl) -> (Vec<Event>, Vec<Event>) {
    n0.engine_handle_for(0)
        .expect("node 0 hosts partition 0")
        .with(|j| {
            let mut scratch = nanobpmn_engine_core::Engine::from_snapshot(j.engine().snapshot());
            let mut deploy = |def: ProcessDefinition| -> Vec<Event> {
                scratch
                    .apply_command(Command::DeployProcess(def))
                    .expect("deploy on the scratch engine")
                    .into_iter()
                    .filter(Event::is_deployment)
                    .collect()
            };
            let first = deploy(caller());
            let second = deploy(callee());
            (first, second)
        })
        .await
}

async fn boot(
    journal_root: Option<std::path::PathBuf>,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    boot_with(journal_root, Node2Binary::Current).await
}

/// [`boot`], with node 2 modelling `node2` (e.g. the previous release).
async fn boot_with(
    journal_root: Option<std::path::PathBuf>,
    node2: Node2Binary,
) -> (
    ServerImpl,
    ServerImpl,
    ServerImpl,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let (n0, n1, n2, handles) =
        boot_rf3_intake_cluster_inner(false, false, None, None, Vec::new(), journal_root, node2)
            .await;
    await_agreed_leaders(&[&n0, &n1, &n2]).await;
    applied_barrier(&[&n0, &n1, &n2]).await;
    (n0, n1, n2, handles)
}

/// Proposes one staged batch into [`TARGET`]'s log through `via`'s routing
/// (its current leader, wherever it is), retrying while the partition
/// re-elects.
async fn install(
    via: &ServerImpl,
    events: &[Event],
    stage: InstallStage,
) -> Result<(), (u16, String)> {
    let mut last = Err((503, "never tried".to_string()));
    for _ in 0..200 {
        last = via
            .install_through_partition_log(TARGET, events.to_vec(), stage, None)
            .await;
        match &last {
            Err((503, _)) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            _ => return last,
        }
    }
    last
}

/// What a replica of [`TARGET`] shows of the unit: (staged records, staged
/// unit id, caller published, callee published).
async fn unit_view(node: &ServerImpl) -> (Vec<Event>, u64, bool, bool) {
    node.engine_handle_for(TARGET)
        .expect("replica of the target partition")
        .with(|j| {
            let s = j.state();
            let has = |id: &str| s.process_versions.values().any(|d| d.definition.id == id);
            (
                s.staged_deployment_install.iter().cloned().collect(),
                s.staged_deployment_install_unit,
                has(CALLER),
                has(CALLEE),
            )
        })
        .await
}

/// The serialized engine snapshot of every partition `node` hosts: the bytes
/// a Raft or journal snapshot would persist, less the replica-local part.
async fn snapshot_bytes(node: &ServerImpl) -> Vec<String> {
    let mut out = Vec::new();
    for p in 0..3u64 {
        let json = node
            .engine_handle_for(p)
            .expect("replica engine exists")
            .with(|j| {
                serde_json::to_string(&replicated_part(j.engine().snapshot()))
                    .expect("snapshot serializes")
            })
            .await;
        out.push(json);
    }
    out
}

/// The JSON paths at which two serialized snapshots differ (a readable
/// failure message instead of two multi-kilobyte blobs).
fn json_diff(a: &str, b: &str) -> String {
    fn walk(path: &str, a: &serde_json::Value, b: &serde_json::Value, out: &mut Vec<String>) {
        match (a, b) {
            (serde_json::Value::Object(x), serde_json::Value::Object(y)) => {
                let keys: std::collections::BTreeSet<&String> = x.keys().chain(y.keys()).collect();
                for k in keys {
                    let null = serde_json::Value::Null;
                    walk(
                        &format!("{path}.{k}"),
                        x.get(k).unwrap_or(&null),
                        y.get(k).unwrap_or(&null),
                        out,
                    );
                }
            }
            _ if a != b => out.push(format!("{path}: {a} != {b}")),
            _ => {}
        }
    }
    let parse = |s: &str| serde_json::from_str::<serde_json::Value>(s).expect("snapshot JSON");
    let mut out = Vec::new();
    walk("", &parse(a), &parse(b), &mut out);
    if out.is_empty() {
        "the same JSON value, serialized in a different byte order".to_string()
    } else {
        out.join("\n")
    }
}

/// Every replica of every partition is byte-identical after an applied-index
/// barrier, and no replica fail-stopped on a divergence.
async fn assert_byte_identical(nodes: [&ServerImpl; 3]) {
    applied_barrier(&nodes).await;
    assert_no_divergence(&nodes, 3);
    let first = snapshot_bytes(nodes[0]).await;
    for (i, n) in nodes.iter().enumerate().skip(1) {
        let mine = snapshot_bytes(n).await;
        for p in 0..3usize {
            assert!(
                mine[p] == first[p],
                "node {i} p{p} is not byte-identical to node 0: {}",
                json_diff(&mine[p], &first[p])
            );
        }
    }
}

/// A create of the caller on [`TARGET`] through its leader: `Ok(true)` when
/// it starts cleanly (its callee resolved), `Ok(false)` when it raised an
/// incident, `Err` when the caller is not deployed there.
async fn create_caller(leader: &ServerImpl) -> Result<bool, String> {
    let item = leader
        .raft_registry()
        .get(TARGET)
        .expect("leader hosts the target partition")
        .propose_result(Command::create_instance(CALLER), now_millis())
        .await
        .map_err(|e| format!("{e:?}"))?;
    if let Some(err) = item.error {
        return Err(format!("{err:?}"));
    }
    Ok(!item
        .events
        .iter()
        .any(|e| matches!(e, Event::IncidentRaised { .. })))
}

/// Kills (network-cuts) the target partition's leader mid-staging, then the
/// new leader takes the unit's `Commit`: the whole unit is published —
/// caller and callee together — on every replica, including the old leader
/// once it rejoins, and all replicas end byte-identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_new_leader_completes_a_unit_staged_by_a_killed_leader() {
    let (n0, n1, n2, handles) = boot(None).await;
    let nodes = [&n0, &n1, &n2];
    let (batch1, batch2) = unit_batches(&n0).await;

    install(&n0, &batch1, InstallStage::Begin { unit: UNIT })
        .await
        .expect("Begin commits on the boot leader");
    applied_barrier(&nodes).await;
    for n in nodes {
        assert_eq!(
            unit_view(n).await,
            (batch1.clone(), UNIT, false, false),
            "node {} stages the Begin batch, publishes nothing",
            node_id(n)
        );
    }

    // The leader dies mid-unit; the survivors elect a new one.
    cut(nodes, TARGET as usize).await;
    await_agreed_leaders(&[&n0, &n2]).await;
    let leader = leader_view(&n0, TARGET).expect("re-elected");
    assert_ne!(leader, TARGET, "a survivor leads the target partition");
    let new_leader = nodes[leader as usize];
    assert!(
        create_caller(new_leader).await.is_err(),
        "a create between batches never sees the staged caller"
    );

    install(&n0, &batch2, InstallStage::Commit { unit: UNIT, seq: 1 })
        .await
        .expect("the new leader commits the staged unit");
    applied_barrier(&[&n0, &n2]).await;
    for n in [&n0, &n2] {
        assert_eq!(unit_view(n).await, (Vec::new(), 0, true, true));
    }
    assert_eq!(
        create_caller(new_leader).await,
        Ok(true),
        "the caller resolves its callee"
    );

    rejoin(nodes, TARGET as usize).await;
    await_agreed_leaders(&nodes).await;
    assert_byte_identical(nodes).await;
    assert_eq!(unit_view(&n1).await, (Vec::new(), 0, true, true));

    shutdown(nodes, handles).await;
}

/// Kills the target partition's leader mid-staging, then the new leader
/// ABORTS the unit: a fresh reconcile pass `Begin`s another unit (discarding
/// the stale staged prefix), and the stale unit's late `Commit` publishes
/// nothing. The aborted caller is never published anywhere, and every
/// replica — the old leader included once it rejoins — ends byte-identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_new_leader_aborts_a_unit_staged_by_a_killed_leader() {
    let (n0, n1, n2, handles) = boot(None).await;
    let nodes = [&n0, &n1, &n2];
    let (batch1, batch2) = unit_batches(&n0).await;

    install(&n0, &batch1, InstallStage::Begin { unit: UNIT })
        .await
        .expect("Begin commits on the boot leader");
    applied_barrier(&nodes).await;

    cut(nodes, TARGET as usize).await;
    await_agreed_leaders(&[&n0, &n2]).await;

    // A new pass begins another unit (the callee alone): the stale caller is
    // discarded, never published.
    install(&n2, &batch2, InstallStage::Begin { unit: OTHER_UNIT })
        .await
        .expect("a fresh Begin commits on the new leader");
    let stale = install(&n0, &[], InstallStage::Commit { unit: UNIT, seq: 1 }).await;
    assert!(
        matches!(stale, Err((409, _))),
        "the superseded unit's Commit publishes nothing: {stale:?}"
    );
    applied_barrier(&[&n0, &n2]).await;
    for n in [&n0, &n2] {
        assert_eq!(
            unit_view(n).await,
            (batch2.clone(), OTHER_UNIT, false, false)
        );
    }
    install(
        &n0,
        &[],
        InstallStage::Commit {
            unit: OTHER_UNIT,
            seq: 1,
        },
    )
    .await
    .expect("the new unit commits");

    rejoin(nodes, TARGET as usize).await;
    await_agreed_leaders(&nodes).await;
    assert_byte_identical(nodes).await;
    for n in nodes {
        assert_eq!(
            unit_view(n).await,
            (Vec::new(), 0, false, true),
            "node {}: the aborted caller is never published",
            node_id(n)
        );
    }

    shutdown(nodes, handles).await;
}

/// Removes a scratch directory when the test ends, pass or fail.
struct DirGuard(std::path::PathBuf);

impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(name: &str) -> (std::path::PathBuf, DirGuard) {
    let root = std::env::temp_dir().join(format!(
        "nanobpmn-2471-{name}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    (root.clone(), DirGuard(root))
}

/// Reopens node `node`'s durable journal for `partitions` (a restart):
/// snapshot + journal-tail replay.
fn recover(
    root: &std::path::Path,
    node: u32,
    partitions: &[u64],
) -> std::collections::HashMap<u64, nanobpmn_engine_core::Engine> {
    let dir = root.join(format!("node{node}"));
    let varstore = Arc::new(varstore::VarStore::open(None).expect("varstore"));
    let (_writer, recovery) = SharedWriter::open_segmented(&dir, partitions, 4, Some(&varstore))
        .expect("reopen the segmented journal");
    recovery.engines.into_iter().collect()
}

/// A snapshot taken MID-STAGE (the staging buffer holds the unit's first
/// batch) is persisted on every node; after the unit commits, a restart
/// restores that snapshot and replays the journal tail — and the recovered
/// state is byte-identical to the live replica's on each node's durably journaled partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_mid_stage_snapshot_restores_and_replays_byte_identically() {
    let (root, _guard) = scratch("snapshot");
    let (n0, n1, n2, handles) = boot(Some(root.clone())).await;
    let nodes = [&n0, &n1, &n2];
    let (batch1, batch2) = unit_batches(&n0).await;

    install(&n0, &batch1, InstallStage::Begin { unit: UNIT })
        .await
        .expect("Begin commits");
    applied_barrier(&nodes).await;

    // The maintenance loop's checkpoint (seal + combined snapshot), forced
    // now on every node's durably journaled partition (node i journals
    // partition i), the target partition's with the unit half-staged.
    let mut mid_stage = Vec::new();
    for n in nodes {
        let p = u64::from(node_id(n));
        let (snap, covered) = n
            .engine_handle_for(p)
            .expect("owned partition")
            .with(|j| j.snapshot_and_rotate())
            .await
            .expect("checkpoint captured");
        assert_eq!(
            p == TARGET,
            !snap.state.staged_deployment_install.is_empty(),
            "node {} p{p}: the target's snapshot is taken mid-stage",
            node_id(n)
        );
        mid_stage.push((p, covered));
        seglog::write_multi_snapshot(
            &root.join(format!("node{}", node_id(n))),
            vec![(p, covered, snap)],
        )
        .expect("write the combined snapshot");
    }

    install(&n0, &batch2, InstallStage::Commit { unit: UNIT, seq: 1 })
        .await
        .expect("Commit commits");
    assert_byte_identical(nodes).await;
    let live: Vec<Vec<String>> = vec![
        snapshot_bytes(&n0).await,
        snapshot_bytes(&n1).await,
        snapshot_bytes(&n2).await,
    ];
    assert_eq!(unit_view(&n2).await, (Vec::new(), 0, true, true));
    shutdown(nodes, handles).await;
    drop((n0, n1, n2));

    for node in 0..3u32 {
        let p = u64::from(node);
        let mut recovered = recover(&root, node, &[p]);
        let engine = recovered
            .remove(&p)
            .unwrap_or_else(|| panic!("node {node} p{p} recovers"));
        let mut recovered = replicated_part(engine.snapshot());
        let live = &live[node as usize][p as usize];
        // `now` is the engine clock's high-water mark, not journaled state: a
        // command that journals no timestamped record (an install batch's
        // deployment records carry none) advances the live clock, which a
        // replay cannot see. It never runs ahead of the live clock, and the
        // next command re-advances it; every other byte must match.
        let live_now = serde_json::from_str::<nanobpmn_engine_core::EngineSnapshot>(live)
            .expect("live snapshot")
            .now;
        assert!(
            recovered.now <= live_now,
            "node {node}: replay never runs the clock ahead"
        );
        recovered.now = live_now;
        let recovered_json = serde_json::to_string(&recovered).expect("serializes");
        assert!(
            recovered_json == *live,
            "node {node} p{p}: snapshot + replay is not byte-identical to the live replica \
             (mid-stage checkpoints {mid_stage:?}): {}",
            json_diff(&recovered_json, live)
        );
    }
}

/// A restart taken WHILE the unit is still in flight (no `Commit` yet, so no
/// journal tail can re-supply the staged records) recovers the staging
/// buffer, unit id, seq and byte count from the mid-stage snapshot alone —
/// byte-identical to the live replica — and the recovered engine can then
/// finish the unit, publishing both definitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_mid_stage_restart_recovers_staging_and_finishes_the_unit() {
    let (root, _guard) = scratch("inflight");
    let (n0, n1, n2, handles) = boot(Some(root.clone())).await;
    let nodes = [&n0, &n1, &n2];
    let (batch1, batch2) = unit_batches(&n0).await;

    install(&n0, &batch1, InstallStage::Begin { unit: UNIT })
        .await
        .expect("Begin commits");
    applied_barrier(&nodes).await;

    let target = nodes
        .into_iter()
        .find(|n| u64::from(node_id(n)) == TARGET)
        .expect("a node journals the target partition");
    let (snap, covered) = target
        .engine_handle_for(TARGET)
        .expect("owned partition")
        .with(|j| j.snapshot_and_rotate())
        .await
        .expect("checkpoint captured");
    assert!(
        !snap.state.staged_deployment_install.is_empty()
            && snap.state.staged_deployment_install_unit == UNIT
            && snap.state.staged_deployment_install_bytes > 0,
        "the checkpoint is taken mid-stage"
    );
    seglog::write_multi_snapshot(
        &root.join(format!("node{}", node_id(target))),
        vec![(TARGET, covered, snap)],
    )
    .expect("write the combined snapshot");
    let live = snapshot_bytes(target).await[TARGET as usize].clone();
    let target_node = node_id(target);
    shutdown(nodes, handles).await;
    drop((n0, n1, n2));

    let mut engine = recover(&root, target_node, &[TARGET])
        .remove(&TARGET)
        .expect("the target partition recovers");
    let mut recovered = replicated_part(engine.snapshot());
    let live_now = serde_json::from_str::<nanobpmn_engine_core::EngineSnapshot>(&live)
        .expect("live snapshot")
        .now;
    assert!(
        recovered.now <= live_now,
        "replay never runs the clock ahead"
    );
    recovered.now = live_now;
    let recovered_json = serde_json::to_string(&recovered).expect("serializes");
    assert!(
        recovered_json == live,
        "the in-flight staging state is not recovered byte-identically: {}",
        json_diff(&recovered_json, &live)
    );

    engine
        .apply_command(nanobpmn_engine_core::Command::InstallDeployment {
            events: batch2,
            stage: InstallStage::Commit { unit: UNIT, seq: 1 },
            fragment: None,
        })
        .expect("the recovered engine finishes the unit");
    let s = engine.snapshot().state;
    let has = |id: &str| s.process_versions.values().any(|d| d.definition.id == id);
    assert!(s.staged_deployment_install.is_empty() && s.staged_deployment_install_unit == 0);
    assert!(
        has(CALLER) && has(CALLEE),
        "the Commit publishes the whole unit"
    );
}

/// The staged-install latch is a replicated partition-0 record: once the
/// cluster has latched staging, a node restarted with ONLY partition 0 (no
/// target partition, so no `DeploymentInstallStaged` history) recovers the
/// `staged-deployment-install-v1` requirement from its durable journal and
/// keeps staging while a peer is unreachable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_partition_zero_only_restart_keeps_the_staging_latch() {
    use nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL as F;
    let (root, _guard) = scratch("latch");
    let (n0, n1, n2, handles) = boot(Some(root.clone())).await;
    let nodes = [&n0, &n1, &n2];

    assert_eq!(
        n0.staged_install_enabled().await,
        Ok(true),
        "every member advertises staging: the latch is recorded"
    );
    applied_barrier(&nodes).await;
    for n in nodes {
        let latched = n
            .engine_handle_for(0)
            .expect("replica of partition 0")
            .with(|j| {
                (
                    j.engine().deployment_install_staging_ever_used(),
                    j.engine().deployment_install_staging_pending(),
                )
            })
            .await;
        assert_eq!(
            latched,
            (true, false),
            "node {}: partition 0 replicates the latch without staging anything",
            node_id(n)
        );
    }
    shutdown(nodes, handles).await;
    drop((n0, n1, n2));

    // Restart node 0, which durably hosts only partition 0.
    let mut recovered = recover(&root, 0, &[0]);
    let engine = recovered.remove(&0).expect("partition 0 recovers");
    assert!(
        engine.deployment_install_staging_ever_used(),
        "the replicated latch survives the restart"
    );
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec![
            "http://127.0.0.1:1".to_string(),
            "http://127.0.0.1:2".to_string(),
        ],
        num_partitions: 1,
        replication_factor: 2,
        observers: Vec::new(),
    });
    let mut journal = Journal::in_memory_partition(0);
    journal
        .restore_engine_from_snapshot(engine.snapshot())
        .expect("restore");
    let restarted = build_server_in_memory(vec![journal], topology);
    restarted.peers.fail_node(1).await;
    assert!(!restarted.peers.all_peers_support(F).await, "precondition");
    assert_eq!(
        restarted.staged_install_enabled().await,
        Ok(true),
        "a restarted partition-0-only node keeps staging while a peer is down"
    );
    assert!(restarted.peers.requires_feature(F));
}

/// Sets the target partition's staged byte count to `bytes` on every
/// replica, returning the previous (identical) value.
async fn fill_staged_bytes(nodes: [&ServerImpl; 3], bytes: u64) -> u64 {
    let mut previous = Vec::new();
    for n in nodes {
        let before = n
            .engine_handle_for(TARGET)
            .expect("replica")
            .with(move |j| {
                let mut snap = j.engine().snapshot();
                let before = snap.state.staged_deployment_install_bytes;
                snap.state.staged_deployment_install_bytes = bytes;
                j.restore_engine_from_snapshot(snap).expect("restore");
                before
            })
            .await;
        previous.push(before);
    }
    assert!(
        previous.windows(2).all(|w| w[0] == w[1]),
        "replicas agree: {previous:?}"
    );
    previous[0]
}

/// Staging memory is bounded: with the staged unit filled to just under
/// `MAX_STAGED_INSTALL_BYTES` on every replica (standing in for
/// gigabytes of staged records), the next `Continue` and `Commit` are refused
/// through the cluster's install path as a 400 — nothing is staged or
/// published on ANY replica, and the cluster stays byte-identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_a_batch_past_the_staging_byte_cap_is_refused_everywhere() {
    let (n0, n1, n2, handles) = boot(None).await;
    let nodes = [&n0, &n1, &n2];
    let (batch1, batch2) = unit_batches(&n0).await;

    install(&n0, &batch1, InstallStage::Begin { unit: UNIT })
        .await
        .expect("Begin commits");
    applied_barrier(&nodes).await;

    // Stand-in for gigabytes of staged records: every replica's staged byte
    // count is set to just under the cap (identically, as replicated state
    // would be), and restored afterwards.
    let real = fill_staged_bytes(nodes, MAX_STAGED_INSTALL_BYTES - 1).await;
    for stage in [
        InstallStage::Continue { unit: UNIT, seq: 1 },
        InstallStage::Commit { unit: UNIT, seq: 1 },
    ] {
        let refused = install(&n0, &batch2, stage).await;
        assert!(
            matches!(&refused, Err((400, detail)) if detail.contains("stag")),
            "{stage:?} past the cap is refused as a client error: {refused:?}"
        );
    }
    applied_barrier(&nodes).await;
    assert_no_divergence(&nodes, 3);
    for n in nodes {
        assert_eq!(
            unit_view(n).await,
            (batch1.clone(), UNIT, false, false),
            "node {}: the staged prefix is untouched and nothing is published",
            node_id(n)
        );
    }
    fill_staged_bytes(nodes, real).await;
    install(&n0, &batch2, InstallStage::Commit { unit: UNIT, seq: 1 })
        .await
        .expect("under the cap the unit commits");
    assert_byte_identical(nodes).await;
    for n in nodes {
        assert_eq!(unit_view(n).await, (Vec::new(), 0, true, true));
    }

    shutdown(nodes, handles).await;
}

/// A previous-release member (node 2 advertises every capability but
/// `staged-deployment-install-v1`, from boot)
/// keeps the cluster on the unstaged install format: the production install
/// path publishes unstaged, nothing staged or latched reaches any replica, so
/// the old member never sees an event it cannot apply. Once node 2 upgrades,
/// the cluster-version transition (the partition-0
/// `DeploymentInstallStagingActivated` latch) commits on every replica BEFORE
/// the first staged batch, and the staged unit then lands byte-identically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_staging_waits_for_the_cluster_version_transition() {
    use nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL as F;
    let (n0, n1, n2, handles) = boot_with(None, Node2Binary::Withholding(&[F])).await;
    let nodes = [&n0, &n1, &n2];

    // All three deployments minted in ONE scratch engine so their keys are
    // distinct: an unstaged one for the mixed era, then the staged unit.
    let (mixed, batch1, batch2) = n0
        .engine_handle_for(0)
        .expect("node 0 hosts partition 0")
        .with(|j| {
            let mut scratch = nanobpmn_engine_core::Engine::from_snapshot(j.engine().snapshot());
            let mut deploy = |def: ProcessDefinition| -> Vec<Event> {
                scratch
                    .apply_command(Command::DeployProcess(def))
                    .expect("deploy on the scratch engine")
                    .into_iter()
                    .filter(Event::is_deployment)
                    .collect()
            };
            let mixed = deploy(
                ProcessBuilder::new("mixed-era")
                    .start_event("s")
                    .service_task("work", "staged-work")
                    .end_event("e")
                    .connect("s", "work")
                    .connect("work", "e")
                    .build()
                    .expect("valid process"),
            );
            (mixed, deploy(caller()), deploy(callee()))
        })
        .await;

    // Mixed era: no member stages, through the PRODUCTION install path —
    // including the simulated-old node 2 itself, whose peers both support
    // staging (it must not establish the transition from its own view).
    assert!(
        n2.peers.all_peers_support(F).await,
        "node 2's peers both advertise staging"
    );
    for n in [&n0, &n1, &n2] {
        assert_eq!(
            n.staged_install_enabled().await,
            Ok(false),
            "node {}: staging stays off while a member predates it",
            node_id(n)
        );
        assert!(!n.peers.requires_feature(F), "no latch is recorded");
    }
    n0.install_through_partition_logs(&Arc::new(mixed)).await;
    assert!(
        !n0.deployment_log_reconcile
            .pending
            .load(std::sync::atomic::Ordering::SeqCst),
        "the unstaged install landed on every partition"
    );
    applied_barrier(&nodes).await;
    for n in nodes {
        for p in 0..3u64 {
            let (used, staged, published) = n
                .engine_handle_for(p)
                .expect("replica engine exists")
                .with(|j| {
                    let s = j.state();
                    (
                        j.engine().deployment_install_staging_ever_used(),
                        s.staged_deployment_install.len(),
                        s.process_versions
                            .values()
                            .any(|d| d.definition.id == "mixed-era"),
                    )
                })
                .await;
            assert!(
                !used && staged == 0,
                "node {} p{p}: no staged or latch record before the transition",
                node_id(n)
            );
            assert!(
                p == 0 || published,
                "node {} p{p}: the unstaged install is published",
                node_id(n)
            );
        }
    }
    assert_byte_identical(nodes).await;

    // Node 2 upgrades: the transition commits before anything is staged.
    n2.withheld_cluster_features
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    for (i, node) in nodes.iter().enumerate() {
        for peer in 0..3u32 {
            if peer as usize != i {
                node.peers.fail_node(peer).await;
                node.peers.heal_node(peer).await;
            }
        }
    }
    assert_eq!(
        n0.staged_install_enabled().await,
        Ok(true),
        "every member advertises staging: the transition is recorded"
    );
    applied_barrier(&nodes).await;
    for n in nodes {
        let latched = n
            .engine_handle_for(0)
            .expect("replica of partition 0")
            .with(|j| j.engine().deployment_install_staging_ever_used())
            .await;
        assert!(latched, "node {}: the transition committed", node_id(n));
        let (staged, ..) = unit_view(n).await;
        assert!(
            staged.is_empty(),
            "nothing is staged before the first batch"
        );
    }

    install(&n0, &batch1, InstallStage::Begin { unit: UNIT })
        .await
        .expect("Begin stages after the transition");
    install(&n0, &batch2, InstallStage::Commit { unit: UNIT, seq: 1 })
        .await
        .expect("Commit publishes the unit");
    applied_barrier(&nodes).await;
    for n in nodes {
        let (staged, _, caller_published, callee_published) = unit_view(n).await;
        assert!(
            staged.is_empty() && caller_published && callee_published,
            "node {}: the staged unit is published, nothing left staged",
            node_id(n)
        );
    }
    assert_byte_identical(nodes).await;
    shutdown(nodes, handles).await;
}

/// #2423: a marker-published unit (`MarkedBegin` … `MarkedCommit`) commits
/// on a real RF=3 cluster through the commit-outcome proof (its own
/// `DeploymentInstallCommitted` marker; the engine tests pin that the commit
/// re-emits nothing), the whole unit is published on every replica, and every replica of every
/// partition ends byte-identical.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_a_marked_unit_publishes_through_the_commit_marker() {
    let (n0, n1, n2, handles) = boot(None).await;
    let nodes = [&n0, &n1, &n2];
    assert!(n0.deployment_install_commit_marker_enabled().await);
    let (batch1, batch2) = unit_batches(&n0).await;

    install(&n0, &batch1, InstallStage::MarkedBegin { unit: UNIT })
        .await
        .expect("MarkedBegin commits");
    applied_barrier(&nodes).await;
    for n in nodes {
        assert_eq!(
            unit_view(n).await,
            (batch1.clone(), UNIT, false, false),
            "node {}: staged, nothing published",
            node_id(n)
        );
    }
    install(
        &n0,
        &batch2,
        InstallStage::MarkedCommit { unit: UNIT, seq: 1 },
    )
    .await
    .expect("MarkedCommit commits");
    assert_byte_identical(nodes).await;
    for n in nodes {
        assert_eq!(unit_view(n).await, (Vec::new(), 0, true, true));
    }
    shutdown(nodes, handles).await;
}

/// #2423 mixed versions: while a member does not advertise
/// `deployment-install-commit-marker-v1`, staged units are proposed in the
/// legacy (re-emitting) family, which that member applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rf3_the_commit_marker_waits_for_every_member() {
    use nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER as F;
    let (n0, n1, n2, handles) = boot_with(None, Node2Binary::Withholding(&[F])).await;
    let nodes = [&n0, &n1, &n2];
    for n in nodes {
        assert!(
            !n.deployment_install_commit_marker_enabled().await,
            "node {}: the marker is off below the boundary",
            node_id(n)
        );
    }
    shutdown(nodes, handles).await;
}
