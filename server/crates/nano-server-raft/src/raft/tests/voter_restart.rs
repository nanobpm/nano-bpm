//! #4603 (review): a snapshot that ends in blank entries covers more than any
//! projection ever got. A voter that restarts from one must not take that for
//! missing history: with every voter in that state none could give the others
//! a copy, and reads would stay refused.

use std::time::Duration;

use nano_server_storage::readstore::ReadStore;
use nano_server_storage::voter_projector::VoterProjector;
use nano_server_storage::voter_tap::VoterTap;

use super::*;
use crate::raft_net::LocalCluster;

const VOTERS: u64 = 3;

/// One voter with a durable log, engine and read-model store.
struct Voter {
    part: RaftPartition,
    engine: DeepthiHandle,
    tap: Arc<VoterTap>,
    projector: VoterProjector,
}

impl Voter {
    async fn boot(dir: &Path, id: u64, cluster: &LocalCluster) -> Self {
        let dir = dir.join(id.to_string());
        std::fs::create_dir_all(&dir).expect("a directory");
        let store = ReadStore::open(Some(&dir.join("read-model.sqlite"))).expect("opens");
        let projector = VoterProjector::new(Arc::new(store)).expect("reads the cursor");
        let engine = durable_engine(&dir.join("journal"));
        let tap = Arc::new(VoterTap::new(10_000));
        let fed = Arc::clone(&tap);
        engine.with(move |j| j.set_voter_tap(fed)).await;
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let part = RaftPartition::bootstrap_member(
            id,
            0,
            engine.clone(),
            transport,
            Some(dir.join("raft")),
        )
        .await
        .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        Self {
            part,
            engine,
            tap,
            projector,
        }
    }

    /// Projects what is queued, as the projector thread does.
    fn project(&mut self) {
        self.projector
            .step(&self.tap, usize::MAX, Duration::ZERO)
            .expect("projects");
        self.projector.report(&self.tap).expect("syncs");
    }

    fn applied(&self) -> u64 {
        let applied = self.part.raft.metrics().borrow_watched().last_applied;
        applied.map_or(0, |l| l.index)
    }

    async fn crash(self) {
        self.part.crash().await.expect("crash");
        drop(self.part);
        shutdown_engine(self.engine).await;
    }
}

/// Keeps every projection going until `done`.
async fn project_until(voters: &mut [Voter], what: &str, done: impl Fn(&[Voter]) -> bool) {
    let reached = wait_until(20_000, || {
        voters.iter_mut().for_each(Voter::project);
        done(voters)
    })
    .await;
    let state: Vec<_> = voters
        .iter()
        .map(|v| (v.applied(), v.projector.cursor(), v.projector.missing()))
        .collect();
    assert!(reached, "{what}: {state:?}");
}

/// The index `leader`'s log ends at once everyone applied it.
async fn settle(voters: &mut [Voter], what: &str) -> (usize, u64) {
    let settled = |voters: &[Voter]| {
        let leader = voters[0]
            .part
            .raft
            .metrics()
            .borrow_watched()
            .current_leader?;
        let leader = usize::try_from(leader).ok()?;
        let last = voters[leader]
            .part
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index?;
        voters
            .iter()
            .all(|v| {
                let m = v.part.raft.metrics().borrow_watched().clone();
                m.current_leader == Some(leader as u64) && v.applied() == last
            })
            .then_some((leader, last))
    };
    project_until(voters, what, |v| settled(v).is_some()).await;
    settled(voters).expect("still settled")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn voters_restarted_from_snapshots_that_end_in_blank_entries_miss_nothing() {
    let dir = unique_log_dir("4603-blank-snapshot");
    let boot_all = async || {
        let cluster = LocalCluster::default();
        let mut voters = Vec::new();
        for id in 0..VOTERS {
            voters.push(Voter::boot(&dir, id, &cluster).await);
        }
        voters
    };
    let mut voters = boot_all().await;
    let members = (0..VOTERS).map(|id| (id, BasicNode::new(format!("local-{id}"))));
    voters[0]
        .part
        .initialize(members.collect())
        .await
        .expect("form group");
    let (leader, _) = settle(&mut voters, "the first election").await;
    voters[leader]
        .part
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let (leader, journaled) = settle(&mut voters, "the deployment").await;
    project_until(&mut voters, "projected", |all| {
        all.iter().all(|v| v.projector.cursor() == Some(journaled))
    })
    .await;

    // A new leader's first entry is a blank one; each snapshot ends in it.
    let next = (leader + 1) % voters.len();
    let elect = voters[next].part.raft.trigger().elect(false).await;
    elect.expect("the election starts");
    project_until(&mut voters, "a blank entry", |all| {
        all.iter().all(|v| v.applied() > journaled)
    })
    .await;
    let (_, blank) = settle(&mut voters, "the second election").await;
    for v in &voters {
        let build = v.part.raft.trigger().snapshot().await;
        build.expect("the snapshot starts");
    }
    // Log cleanup must not wait for an entry the projection never gets.
    project_until(&mut voters, "snapshots", |all| {
        all.iter().all(|v| v.part.compaction_indices().1 >= blank)
    })
    .await;
    for v in &voters {
        assert_eq!(v.projector.cursor(), Some(journaled));
        assert_eq!(v.tap.overruns(), 0, "cleanup waited for a blank entry");
    }

    // The first restart adopts the snapshot, the second one finds that in the
    // journal; the entries in between are blank ones again.
    for restart in 1..=2 {
        for v in voters {
            v.crash().await;
        }
        voters = boot_all().await;
        settle(&mut voters, "a restart").await;
        for v in &mut voters {
            v.project();
            let at = (v.projector.cursor(), v.projector.missing());
            assert_eq!(at, (Some(journaled), None), "restart {restart}");
            let last = v.engine.with(|j| j.last_journaled_entry()).await;
            assert_eq!(last, Some(journaled), "restart {restart}");
        }
    }

    // New writes follow the cursor.
    let (leader, _) = settle(&mut voters, "a leader").await;
    voters[leader]
        .part
        .propose(deploy_command(), 2_000)
        .await
        .expect("deploy");
    let (_, last) = settle(&mut voters, "a write after the restart").await;
    project_until(&mut voters, "projected", |all| {
        all.iter().all(|v| v.projector.cursor() == Some(last))
    })
    .await;
    for v in voters {
        v.crash().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
