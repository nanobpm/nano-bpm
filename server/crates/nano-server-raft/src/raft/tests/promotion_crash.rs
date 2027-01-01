//! #4828: a leader-durable promotion with a real Raft member in the directory
//! that is swapped, stopped or losing power at every stage. The protocol on
//! its own is tested in `self_promotion`.

use openraft_legacy::network_v1::ChunkedSnapshotReceiver;

use super::log_gap::{boot_member, engine};
use super::*;
use crate::lineage_gate::History;
use crate::raft_logstore::assert_no_open_files;
use crate::self_promotion::{LocalKind, LocalLineage, begin, commit, inspect};

const EPOCH: u64 = 3;

/// How far a promotion got before the stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Stage {
    Swapped,
    Built,
    Snapshotted,
    Committed,
    Written,
}

const STAGES: [Stage; 5] = [
    Stage::Swapped,
    Stage::Built,
    Stage::Snapshotted,
    Stage::Committed,
    Stage::Written,
];

fn create_command() -> Command {
    Command::CreateInstance {
        process_id: "p".into(),
        variables: Default::default(),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: None,
        version: None,
    }
}

/// The engine of a survivor that knows process `p`. With `replica`, it got it
/// through a durable member in `dir`, now closed for the promotion.
async fn survivor(dir: &Path, replica: bool) -> DeepthiHandle {
    let engine = engine();
    if replica {
        let old = RaftPartition::bootstrap_single_durable(
            0,
            0,
            "http://self".into(),
            engine.clone(),
            dir,
        )
        .await
        .expect("the old member");
        old.propose(deploy_command(), 1_000).await.expect("deploy");
        drop(old.retire().await.expect("retire"));
        assert_no_open_files(dir);
    } else {
        let (_, durable) = engine
            .with(|journal| journal.apply_command(deploy_command()))
            .await
            .expect("deploy");
        durable.wait().await;
    }
    engine
}

/// Promotes on `dir` like the gateway does, up to `last`, telling `reached`
/// each stage. Returns the member, if there is one yet.
async fn promote(
    dir: &Path,
    engine: DeepthiHandle,
    from: History,
    last: Stage,
    reached: impl Fn(Stage),
) -> Option<RaftPartition> {
    begin(dir, EPOCH, from, crate::self_promotion::GaveUp::Nothing).expect("begin");
    reached(Stage::Swapped);
    if last == Stage::Swapped {
        return None;
    }
    let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
    let part =
        RaftPartition::bootstrap_fresh_durable_member(0, 0, engine, transport, dir.to_path_buf())
            .await
            .expect("the new member");
    part.hold_proposals();
    part.initialize(BTreeMap::from([(0, BasicNode::new("http://self"))]))
        .await
        .expect("initialize");
    part.wait_for_self_leadership(std::time::Duration::from_secs(10))
        .await
        .expect("lead");
    reached(Stage::Built);
    if last >= Stage::Snapshotted {
        part.compact_to_applied(10_000).await.expect("snapshot");
        reached(Stage::Snapshotted);
    }
    if last >= Stage::Committed {
        commit(dir, EPOCH).expect("commit");
        reached(Stage::Committed);
        part.release_proposals();
    }
    if last >= Stage::Written {
        part.propose(create_command(), 2_000).await.expect("write");
        reached(Stage::Written);
    }
    Some(part)
}

/// Restarts on `dir` after a stop past `reached`: exactly one copy is there,
/// it is the promoted one from the commit on, and it holds all it should.
async fn assert_restarts(dir: &Path, old: LocalLineage, reached: Option<Stage>, at: &str) {
    let found = inspect(dir, false).unwrap_or_else(|e| panic!("{at}: {e}"));
    let raft_dir = dir.parent().expect("a parent");
    let left: Vec<_> = std::fs::read_dir(raft_dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        // A staging file a write left is overwritten by the next one.
        .filter(|p| p != dir && p.extension().is_none_or(|e| e != "tmp"))
        .collect();
    assert!(left.is_empty(), "{at}: {left:?}");
    if found.kind != LocalKind::Stamped {
        assert_eq!(found, old, "{at}: back to the old copy");
        assert!(
            reached < Some(Stage::Committed),
            "{at}: the promotion is lost"
        );
        if old.history.entries == 0 {
            return;
        }
    }
    let member = boot_member(dir)
        .await
        .unwrap_or_else(|e| panic!("{at}: {e}"));
    let led = member
        .wait_for_self_leadership(std::time::Duration::from_secs(10))
        .await;
    assert!(led.is_ok(), "{at}: {led:?}");
    let created = member.propose(create_command(), 3_000).await;
    assert!(created.is_ok(), "{at}: the process is lost: {created:?}");
    let instances = member
        .sm_engine()
        .with(|journal| journal.engine().state().instances.len())
        .await;
    // One started now, and the acknowledged one.
    let written = reached == Some(Stage::Written);
    assert!(instances > usize::from(written), "{at}: a write is lost");
    member.crash().await.expect("crash");
}

/// The member directory of partition 0 in a new data directory.
fn data_dir() -> (tempfile::TempDir, std::path::PathBuf) {
    let root = tempfile::tempdir().expect("tempdir");
    let dir = root
        .path()
        .canonicalize()
        .expect("root")
        .join("raft")
        .join("p0");
    (root, dir)
}

/// A retired member's directory can be moved while tasks openraft does not join
/// still own its log and its snapshots: a replication task awaiting an RPC, one
/// sending a snapshot, and a snapshot received only in part.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retired_member_with_late_owners_leaves_a_movable_directory() {
    use tokio::io::AsyncReadExt;

    let (_root, dir) = data_dir();
    let member =
        RaftPartition::bootstrap_single_durable(0, 0, "http://self".into(), engine(), &dir)
            .await
            .expect("member");
    member
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    member.compact_to_applied(10_000).await.expect("snapshot");

    let log_owner = member.log_owner_for_test().expect("a durable log");
    let sent = member.raft.get_snapshot().await.expect("get snapshot");
    let mut sent = sent.expect("a snapshot").snapshot;
    sent.read_u8().await.expect("a live member serves");
    let chunk = openraft_legacy::network_v1::InstallSnapshotRequest {
        vote: Vote::new_committed(99, 9),
        meta: openraft_legacy::network_v1::SnapshotMeta {
            last_log_id: None,
            last_membership: StoredMembership::default(),
            snapshot_id: "4828".into(),
        },
        offset: 0,
        data: b"first".to_vec(),
        done: false,
    };
    member
        .raft
        .install_snapshot(chunk)
        .await
        .expect("the first chunk is received");

    drop(member.retire().await.expect("retire"));
    assert_no_open_files(&dir);
    let moved = dir.with_extension("superseded");
    std::fs::rename(&dir, &moved).expect("move the directory");
    let mut rest = Vec::new();
    let late = sent.read_to_end(&mut rest).await;
    assert!(late.is_err(), "a retired member serves nothing more");
    assert!(!dir.exists(), "a late owner writes nothing");
    drop((log_owner, member));
}

/// The process dies after each stage. Runs natively on Windows too, where the
/// swap needs the old member's files closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_killed_at_any_stage_restarts_on_one_copy() {
    for last in STAGES {
        let (_root, dir) = data_dir();
        let engine = survivor(&dir, true).await;
        let old = inspect(&dir, false).expect("the old copy");
        assert!(old.history.entries > 0);
        let part = promote(&dir, engine, old.history, last, |_| {}).await;
        if let Some(part) = part {
            part.crash().await.expect("crash");
        }
        assert_restarts(&dir, old, Some(last), &format!("{last:?}")).await;
    }
}

/// Power is lost anywhere in a promotion, which swaps the directory, publishes
/// a snapshot of the baseline and stamps the lineage. `replica`: whether the
/// node held a durable copy, or not even the directory above it.
#[cfg(unix)]
async fn power_loss_anywhere(replica: bool) {
    use nano_server_storage::powerloss::Recorder;

    let (root, dir) = data_dir();
    let engine = survivor(&dir, replica).await;
    let old = if replica {
        inspect(&dir, false).expect("the old copy")
    } else {
        LocalLineage {
            history: History::default(),
            kind: LocalKind::Original,
            gave_up: crate::self_promotion::GaveUp::Nothing,
        }
    };
    let recorder = Recorder::start(root.path());
    let part = promote(&dir, engine, old.history, Stage::Written, |stage| {
        recorder.step(&format!("{stage:?}"));
    })
    .await
    .expect("a member");
    let images = recorder.take_images();
    drop(recorder);
    part.crash().await.expect("crash");

    let mut booted: Vec<&nano_server_storage::powerloss::Image> = Vec::new();
    // The latest stage first: of equal disks, only the one that must hold the
    // most is restarted.
    for image in images.iter().rev() {
        let same = |i: &&nano_server_storage::powerloss::Image| {
            i.files == image.files && i.dirs == image.dirs
        };
        if booted.iter().any(same) {
            continue;
        }
        booted.push(image);
        let reached = STAGES
            .into_iter()
            .find(|s| image.after == Some(format!("{s:?}")));
        let (lost, dir) = data_dir();
        image.restore(lost.path());
        let at = format!(
            "after {reached:?}, losing {:?}: {:?}",
            image.loss,
            image.files.keys()
        );
        assert_restarts(&dir, old, reached, &at).await;
    }
    eprintln!("{} disks of {} images", booted.len(), images.len());
    assert!(booted.len() > STAGES.len());
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_over_a_copy_survives_a_power_loss_anywhere() {
    power_loss_anywhere(true).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_without_a_copy_survives_a_power_loss_anywhere() {
    power_loss_anywhere(false).await;
}

/// The first member of a new data directory acknowledges a write only once
/// its own directory, and every one above it, survive a power loss.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_write_in_a_new_data_directory_survives_a_power_loss() {
    use nano_server_storage::powerloss::{Loss, Recorder};

    // The data directory is there, or is itself created with the member.
    for member_dir in ["raft/p0", "new-data/raft/p0"] {
        let root = tempfile::tempdir().expect("tempdir");
        let recorder = Recorder::start(root.path());
        let dir = root.path().join(member_dir);
        let member =
            RaftPartition::bootstrap_single_durable(0, 0, "http://self".into(), engine(), &dir)
                .await
                .expect("member");
        member
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        recorder.step("acknowledged");
        let images = recorder.take_images();
        drop(recorder);
        member.crash().await.expect("crash");

        let image = images
            .iter()
            .find(|i| i.after.is_some() && i.loss == Loss::Everything)
            .expect("the disk after the write");
        let lost = tempfile::tempdir().expect("tempdir");
        image.restore(lost.path());
        let member = boot_member(&lost.path().join(member_dir))
            .await
            .expect("boot");
        member
            .wait_for_self_leadership(std::time::Duration::from_secs(10))
            .await
            .unwrap_or_else(|e| panic!("{member_dir}: the vote is lost: {e}"));
        let created = member.propose(create_command(), 2_000).await;
        assert!(created.is_ok(), "{member_dir}: lost: {created:?}");
        member.crash().await.expect("crash");
    }
}
