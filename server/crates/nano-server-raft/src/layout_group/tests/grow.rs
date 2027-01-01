//! The runner of a grow (#4337) with real layout groups and simulated partitions.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use nano_server_runtime::cluster_layout::MemberState;
use nano_server_runtime::layout_change::GrowStep;
use openraft::{CommittedLeaderId, LogId};

use super::*;

const PARTITIONS: usize = 2;

/// The partitions of the whole cluster. All are led by one member, the lowest
/// voter that is up.
#[derive(Default)]
struct World {
    partitions: Mutex<Vec<PartitionView>>,
    /// Every request that changed something, in order.
    changes: Mutex<Vec<(u64, PartitionStep)>>,
    down: Mutex<BTreeSet<u32>>,
    /// Members whose searchable copy is not complete.
    incomplete: Mutex<BTreeSet<u32>>,
    /// Members that do not get the log of a partition.
    lagging: Mutex<BTreeSet<u32>>,
    /// The newest layout version each member took over.
    followed: Mutex<BTreeMap<u32, u64>>,
}

fn entry(index: u64) -> LogId<NodeId> {
    LogId::new(CommittedLeaderId::new(1, 0), index)
}

impl World {
    fn new() -> Arc<Self> {
        let first = PartitionView {
            entry: entry(0),
            voters: vec![BTreeSet::from([0])],
            learners: BTreeSet::new(),
            caught_up: BTreeSet::new(),
        };
        Arc::new(Self {
            partitions: Mutex::new(vec![first; PARTITIONS]),
            ..Self::default()
        })
    }

    fn voters(&self) -> Vec<Vec<BTreeSet<u32>>> {
        let all = self.partitions.lock().unwrap();
        all.iter().map(|p| p.voters.clone()).collect()
    }
}

struct Member(Arc<World>, u32);

impl Member {
    fn leads(&self, view: &PartitionView) -> bool {
        let down = self.0.down.lock().unwrap();
        let quorum = |set: &BTreeSet<u32>| set.difference(&down).count() * 2 > set.len();
        let voters = view.voters.iter().flatten();
        view.voters.iter().all(quorum)
            && voters.filter(|m| !down.contains(m)).min() == Some(&self.1)
    }
}

impl PartitionMembers for Member {
    fn view(&self, partition: u64) -> BoxFuture<'_, Option<PartitionView>> {
        let mut view = self.0.partitions.lock().unwrap()[partition as usize].clone();
        let leads = self.leads(&view);
        let down = self.0.down.lock().unwrap();
        view.caught_up = view.learners.iter().copied().collect();
        view.caught_up.extend(view.voters.iter().flatten());
        let lagging = self.0.lagging.lock().unwrap();
        view.caught_up
            .retain(|m| !down.contains(m) && !lagging.contains(m) && *m != self.1);
        Box::pin(async move { leads.then_some(view) })
    }

    fn change(
        &self,
        partition: u64,
        step: PartitionStep,
        expected: LogId<NodeId>,
    ) -> BoxFuture<'_, Result<(), String>> {
        let mut all = self.0.partitions.lock().unwrap();
        let view = &mut all[partition as usize];
        let result = if !self.leads(view) {
            Err("not the leader".into())
        } else if view.entry != expected {
            Err("moved".into())
        } else {
            view.entry = entry(expected.index + 1);
            match &step {
                PartitionStep::AddLearner(m) => {
                    view.learners.insert(*m);
                }
                PartitionStep::RemoveLearner(m) => {
                    view.learners.remove(m);
                }
                PartitionStep::Voters(to) => {
                    let joint = view.voters.len() == 1 && view.voters[0] != *to;
                    let old = view.voters.last().unwrap().clone();
                    view.learners.retain(|m| !to.contains(m));
                    view.voters = if joint {
                        vec![old, to.clone()]
                    } else {
                        vec![to.clone()]
                    };
                }
            }
            self.0.changes.lock().unwrap().push((partition, step));
            Ok(())
        };
        Box::pin(async move { result })
    }

    fn store_is_complete(&self, _: u64) -> BoxFuture<'_, Result<(), String>> {
        let incomplete = self.0.incomplete.lock().unwrap().contains(&self.1);
        Box::pin(async move {
            if incomplete {
                Err("copying".into())
            } else {
                Ok(())
            }
        })
    }

    fn follow(&self, layout: &ClusterLayout) {
        let mut followed = self.0.followed.lock().unwrap();
        let old = followed.insert(self.1, layout.version);
        assert!(old <= Some(layout.version));
    }
}

fn growing(member: u32) -> LayoutSettings {
    let mut s = settings(3, &[], member);
    s.topology = Topology::growing(ClusterSettings {
        node_id: member,
        peers: s.topology.peers.clone(),
        num_partitions: PARTITIONS as u64,
        replication_factor: 3,
        observers: Vec::new(),
    });
    s.growing = true;
    s
}

struct Growing {
    cluster: Cluster,
    world: Arc<World>,
}

impl Growing {
    fn new() -> Self {
        Self {
            cluster: Cluster::new(3, &[]),
            world: World::new(),
        }
    }

    fn start(&mut self, settings: LayoutSettings) {
        let member = settings.topology.node_id;
        self.world.down.lock().unwrap().remove(&member);
        let partitions = Arc::new(Member(self.world.clone(), member));
        self.cluster.open_with(settings, Some(partitions));
        self.cluster.run(member);
    }

    async fn stop(&mut self, member: u32) {
        self.world.down.lock().unwrap().insert(member);
        self.cluster.stop(member).await;
    }

    fn layout(&self, member: u32) -> Option<ClusterLayout> {
        self.cluster.group(member).store.layout()
    }

    /// Whether `members` have the finished layout.
    fn grown(&self, members: &[u32]) -> bool {
        members.iter().all(|&m| {
            self.layout(m)
                .is_some_and(|l| l.change.is_none() && l.replication_factor == 3)
        })
    }

    fn assert_grown(&self, member: u32) {
        let layout = self.layout(member).unwrap();
        assert_eq!(layout.layout_voters, [0, 1, 2]);
        assert!(
            layout
                .members
                .iter()
                .all(|m| m.state == MemberState::Active)
        );
        for p in &layout.partitions {
            assert_eq!((&p.voters[..], &p.learners[..]), (&[0, 1, 2][..], &[][..]));
        }
        let all = BTreeSet::from([0, 1, 2]);
        assert_eq!(self.world.voters(), vec![vec![all]; PARTITIONS]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_node_grows_to_three() {
    let mut g = Growing::new();
    g.start(growing(0));
    g.cluster
        .wait("the first member is a cluster", |c| c.stored(&[0]))
        .await;
    assert!(g.cluster.group(0).admits_partitions(0));
    for m in [1, 2] {
        g.start(growing(m));
        assert!(!g.cluster.group(m).admits_partitions(0));
    }
    g.cluster
        .wait("the cluster grew", |_| g.grown(&[0, 1, 2]))
        .await;
    g.assert_grown(2);
    assert!(g.cluster.group(2).admits_partitions(0));
    // The learners come first, and each partition votes in two entries.
    let changes = g.world.changes.lock().unwrap().clone();
    let of_first = changes.iter().filter(|(p, _)| *p == 0).map(|(_, s)| s);
    let all = PartitionStep::Voters(BTreeSet::from([0, 1, 2]));
    let expected = [
        PartitionStep::AddLearner(1),
        PartitionStep::AddLearner(2),
        all.clone(),
        all,
    ];
    assert_eq!(of_first.cloned().collect::<Vec<_>>(), expected);
    let version = g.layout(0).unwrap().version;
    g.cluster
        .wait("every member follows it", |_| {
            let followed = g.world.followed.lock().unwrap();
            followed.len() == 3 && followed.values().all(|v| *v == version)
        })
        .await;
}

/// The votes come first, so that a lost disk loses no write, but a member is not
/// listed for searches before its copy is complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_member_is_searchable_before_its_copy_is_complete() {
    let mut g = Growing::new();
    g.world.incomplete.lock().unwrap().insert(2);
    for m in 0..3 {
        g.start(growing(m));
    }
    let projects = |g: &Growing| {
        let step = g.layout(0).and_then(|l| l.next_step());
        matches!(step, Some(GrowStep::Project { member: 1, .. }))
    };
    g.cluster
        .wait("the copy of member 2 is waited for", |_| projects(&g))
        .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(projects(&g));
    let layout = g.layout(0).unwrap();
    assert!(layout.partitions.iter().all(|p| p.voters.len() == 3));
    assert!(!layout.partitions[0].projectors.contains(&2));
    g.world.incomplete.lock().unwrap().clear();
    g.cluster.wait("it grew", |_| g.grown(&[0, 1, 2])).await;
    g.assert_grown(0);
}

/// A member that does not have the log yet must not count for a majority.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_member_votes_before_it_has_the_log() {
    let mut g = Growing::new();
    g.world.lagging.lock().unwrap().insert(2);
    for m in 0..3 {
        g.start(growing(m));
    }
    let follows = |g: &Growing| {
        let step = g.layout(0).and_then(|l| l.next_step());
        matches!(step, Some(GrowStep::Follow { member: 1, .. }))
    };
    g.cluster.wait("member 2 follows", |_| follows(&g)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(follows(&g));
    assert_eq!(
        g.world.voters(),
        vec![vec![BTreeSet::from([0])]; PARTITIONS]
    );
    g.world.lagging.lock().unwrap().clear();
    g.cluster.wait("it grew", |_| g.grown(&[0, 1, 2])).await;
    g.assert_grown(0);
}

/// C2: whichever step is running when a member stops, the change goes on once a
/// majority is there again, and ends in the same layout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grow_survives_the_stop_of_any_member_at_any_step() {
    // Each run is a cluster of its own, so only a few run at a time.
    let few = Arc::new(tokio::sync::Semaphore::new(16));
    let mut runs = tokio::task::JoinSet::new();
    for stopped in 0..3u32 {
        for version in 1..32u64 {
            // The first member at every step, the other two by turns.
            if stopped != 0 && version % 4 != u64::from(stopped) {
                continue;
            }
            let few = few.clone();
            runs.spawn(async move {
                let _turn = few.acquire_owned().await.unwrap();
                let mut g = Growing::new();
                for m in 0..3 {
                    g.start(growing(m));
                }
                let reached = |g: &Growing| {
                    g.layout(0)
                        .is_some_and(|l| l.version >= version || g.grown(&[0]))
                };
                while !reached(&g) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                g.stop(stopped).await;
                tokio::time::sleep(Duration::from_millis(300)).await;
                g.start(growing(stopped));
                g.cluster.wait("it grew", |_| g.grown(&[0, 1, 2])).await;
                g.assert_grown(stopped);
            });
        }
    }
    while let Some(run) = runs.join_next().await {
        run.unwrap();
    }
}

/// After a cancel the first member decides alone again, and the same members can
/// be added later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_grow_leaves_one_voter_and_can_start_again() {
    let mut g = Growing::new();
    g.world.lagging.lock().unwrap().extend([1, 2]);
    for m in 0..3 {
        g.start(growing(m));
    }
    let following = |g: &Growing| {
        let step = g.layout(0).and_then(|l| l.next_step());
        matches!(step, Some(GrowStep::Follow { .. }))
    };
    g.cluster
        .wait("the members follow", |_| following(&g))
        .await;
    let refused = g.cluster.group(1).request(ChangeRequest::Cancel).await;
    assert!(refused.unwrap_err().contains("member 0"));
    // The runner can have an entry in flight.
    while let Err(e) = g.cluster.group(0).request(ChangeRequest::Cancel).await {
        assert!(e.contains("not committed yet"), "{e}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    g.cluster
        .wait("it is undone", |_| {
            g.layout(0).is_some_and(|l| l.change.is_none())
        })
        .await;
    let layout = g.layout(0).unwrap();
    assert_eq!((layout.replication_factor, layout.members.len()), (1, 3));
    for p in g.world.partitions.lock().unwrap().iter() {
        assert_eq!(p.voters, [BTreeSet::from([0])]);
        assert_eq!(p.learners, BTreeSet::new());
    }
    // It does not start again by itself.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(g.layout(0).unwrap().change.is_none());
    g.world.lagging.lock().unwrap().clear();
    g.cluster
        .group(0)
        .request(ChangeRequest::Grow)
        .await
        .unwrap();
    g.cluster.wait("it grew", |_| g.grown(&[0, 1, 2])).await;
    g.assert_grown(1);
}

/// M3: a member that joined and then lost its disk has another directory id, so
/// it stays out of the layout group and of the partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joining_member_with_an_emptied_disk_stays_out() {
    let mut g = Growing::new();
    g.world.lagging.lock().unwrap().extend([1, 2]);
    for m in 0..3 {
        g.start(growing(m));
    }
    g.cluster
        .wait("member 2 was added", |_| {
            g.cluster.group(2).admits_partitions(0)
        })
        .await;
    g.stop(2).await;
    g.cluster.empty(2);
    let mut emptied = growing(2);
    emptied.directory_id = "emptied".into();
    g.start(emptied);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(g.cluster.is_out(2));
    assert!(!g.cluster.group(2).admits_partitions(0));
    let waiting = g.cluster.group(2).status().to_string();
    assert!(waiting.contains("another data directory"), "{waiting}");
}

/// The first member never adds a node that was not started to join.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_was_not_started_to_join_is_not_added() {
    let mut g = Growing::new();
    g.start(growing(0));
    g.start(growing(1));
    let mut other = growing(2);
    other.growing = false;
    g.start(other);
    g.cluster
        .wait("the reason is reported", |c| {
            let status = c.group(0).status().to_string();
            status.contains("NANOBPMN_GROW")
        })
        .await;
    assert_eq!(g.layout(0).unwrap().version, 1);
}

fn marked(mark: &str, found: &[&str]) -> Documents {
    Documents::Directory {
        mark: mark.into(),
        found: found.iter().map(|m| m.to_string()).collect(),
    }
}

/// A directory copied from one member to another has all the marks of the first
/// one, so the first one must also find the mark of the other.
#[test]
fn a_copied_document_directory_is_not_shared() {
    let (first, other) = (marked("a", &["a", "b"]), marked("b", &["a", "b"]));
    assert!(first.is_shared_with(&other) && other.is_shared_with(&first));
    let source = marked("a", &["a"]);
    assert!(!source.is_shared_with(&other) && !other.is_shared_with(&source));
}

/// S1: a member without the shared document directory, or without room for the
/// data, is not added, and the reason is reported.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_cannot_hold_a_copy_is_not_added() {
    let unknown = |free| Resources {
        documents: Documents::Unknown("denied".into()),
        free_bytes: free,
        data_bytes: 100,
    };
    let has = |documents: Option<&str>, free: Option<u64>| Resources {
        documents: documents.map_or(Documents::InMemory, |mark| marked(mark, &[mark])),
        free_bytes: free,
        data_bytes: 100,
    };
    for (first, joiner, reason) in [
        (
            has(Some("a"), None),
            has(Some("b"), None),
            "document directory",
        ),
        (has(Some("a"), None), has(None, None), "document directory"),
        (has(None, None), has(Some("a"), None), "document directory"),
        (has(None, None), has(None, Some(99)), "99 bytes of free"),
        // Two members with the same read error do not have the same directory.
        (
            unknown(None),
            unknown(None),
            "cannot use its document directory",
        ),
        (
            has(Some("a"), None),
            unknown(None),
            "cannot use its document directory",
        ),
        (
            unknown(None),
            has(Some("a"), None),
            "cannot use its document directory",
        ),
    ] {
        let mut g = Growing::new();
        for m in 0..3 {
            let mut s = growing(m);
            let own = if m == 2 {
                joiner.clone()
            } else {
                first.clone()
            };
            s.resources = Arc::new(move || Ok(own.clone()));
            g.start(s);
        }
        g.cluster
            .wait("the reason is reported", |c| {
                c.group(0).status().to_string().contains(reason)
            })
            .await;
        assert_eq!(g.layout(0).unwrap().version, 1);
    }
    assert_eq!(has(None, Some(100)).refusal(&has(None, None)), None);
}

/// Starts members 0 and 1 without steps of their own, and takes the steps of member
/// 0 until only member 2 is missing.
async fn with_one_missing(g: &Growing, settings_of: impl Fn(u32) -> LayoutSettings) {
    for m in [1, 0] {
        let partitions = Arc::new(Member(g.world.clone(), m));
        g.cluster.open_with(settings_of(m), Some(partitions));
    }
    let first = g.cluster.group(0);
    let missing = async {
        while !first
            .step()
            .await
            .is_err_and(|w| w.reason.contains("member 2 has not answered"))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), missing)
        .await
        .unwrap();
}

/// The measurement looks at every file, so passes and answers share one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn passes_and_answers_share_one_measurement() {
    let counts: [Arc<AtomicU64>; 2] = Default::default();
    let g = Growing::new();
    with_one_missing(&g, |m| {
        let mut s = growing(m);
        let count = counts[m as usize].clone();
        s.resources = Arc::new(move || {
            count.fetch_add(1, Ordering::Relaxed);
            Ok(Resources::default())
        });
        s
    })
    .await;
    let first = g.cluster.group(0);
    for _ in 0..5 {
        assert!(first.step().await.is_err());
        let asks = (0..5).map(|_| first.handle(g.cluster.hello_of(1)));
        for answer in futures_util::future::join_all(asks).await {
            let hello: Hello = serde_json::from_value(answer.unwrap()).unwrap();
            assert_eq!(hello.grow.unwrap().resources, Resources::default());
        }
    }
    assert_eq!(counts.map(|c| c.load(Ordering::Relaxed)), [1, 1]);
}

/// A measurement is used for a limited time, and a failed one too.
#[tokio::test(start_paused = true)]
async fn an_old_measurement_is_made_again() {
    let count = Arc::new(AtomicU64::new(0));
    let of_ask = count.clone();
    let ask: AskResources = Arc::new(move || match of_ask.fetch_add(1, Ordering::Relaxed) {
        0 => Err("denied".into()),
        _ => Ok(Resources::default()),
    });
    let measurement = Measurement::default();
    for _ in 0..3 {
        assert_eq!(measurement.get(&ask).await, Err("denied".into()));
    }
    tokio::time::advance(measure::REUSE).await;
    for _ in 0..3 {
        assert_eq!(measurement.get(&ask).await, Ok(Resources::default()));
    }
    assert_eq!(count.load(Ordering::Relaxed), 2);
}

/// Other tasks go on while the measurement blocks. Until it is done the member
/// offers nothing that passes a check.
#[tokio::test(flavor = "current_thread")]
async fn a_slow_measurement_stops_no_other_task() {
    let (release, waits) = std::sync::mpsc::channel::<()>();
    let waits = Mutex::new(waits);
    let count = Arc::new(AtomicU64::new(0));
    let of_ask = count.clone();
    let mut s = growing(0);
    s.resources = Arc::new(move || {
        of_ask.fetch_add(1, Ordering::Relaxed);
        let waited = waits.lock().unwrap().recv_timeout(Duration::from_secs(20));
        waited.map_err(|_| "no other task ran".to_string())?;
        Ok(Resources::default())
    });
    let g = Growing::new();
    let group = g.cluster.open(s);
    let hello = g.cluster.hello_of(0);
    let offered = async || {
        let answer = group.handle(hello.clone()).await.unwrap();
        let hello: Hello = serde_json::from_value(answer).unwrap();
        hello.grow.unwrap().resources
    };
    for _ in 0..2 {
        let early = offered().await;
        assert!(early.missing().is_some(), "{early:?}");
        assert!(early.refusal(&Resources::default()).is_some());
        assert!(Resources::default().refusal(&early).is_some());
    }
    let other = tokio::spawn(async move { release.send(()).unwrap() });
    other.await.unwrap();
    while offered().await.missing().is_some() {}
    assert_eq!(offered().await, Resources::default());
    assert_eq!(count.load(Ordering::Relaxed), 1);
}

/// A member whose data is not measured must not count as one without data.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_measurement_does_not_start_the_grow() {
    let fails: fn() -> Result<Resources, String> = || Err("denied".into());
    let panics: fn() -> Result<Resources, String> = || panic!("broken");
    for (failing, ask, reason) in [
        (0, fails, "member 0: its data is not measured: denied"),
        (2, fails, "member 2: its data is not measured: denied"),
        (2, panics, "the measurement panicked"),
    ] {
        let mut g = Growing::new();
        let broken = Arc::new(AtomicBool::new(true));
        for m in 0..3 {
            let mut s = growing(m);
            let broken = broken.clone();
            s.resources = Arc::new(
                move || match m == failing && broken.load(Ordering::Relaxed) {
                    true => ask(),
                    false => Ok(Resources::default()),
                },
            );
            g.start(s);
        }
        g.cluster
            .wait("the reason is reported", |c| {
                c.group(0).status().to_string().contains(reason)
            })
            .await;
        assert_eq!(g.layout(0).unwrap().version, 1);
        // It waits for a good measurement only.
        broken.store(false, Ordering::Relaxed);
        g.cluster.group(failing).measurement.forget();
        g.cluster.wait("it grew", |_| g.grown(&[0, 1, 2])).await;
    }
}

/// After a cancel another member can lead the layout group. It starts the grow
/// again too, and the data it asks room for is still that of member 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_layout_leader_starts_a_cancelled_grow_again() {
    let data = Arc::new(AtomicU64::new(100));
    let settings_of = |m: u32| {
        let mut s = growing(m);
        let data = data.clone();
        s.resources = Arc::new(move || {
            Ok(Resources {
                documents: marked("shared", &["shared"]),
                free_bytes: Some(100),
                data_bytes: match m {
                    0 => data.load(Ordering::Relaxed),
                    _ => 0,
                },
            })
        });
        s
    };
    let mut g = Growing::new();
    g.world.lagging.lock().unwrap().extend([1, 2]);
    for m in 0..3 {
        g.start(settings_of(m));
    }
    let follows = |g: &Growing| {
        let step = g.layout(0).and_then(|l| l.next_step());
        matches!(step, Some(GrowStep::Follow { .. }))
    };
    g.cluster.wait("the members follow", |_| follows(&g)).await;
    while let Err(e) = g.cluster.group(0).request(ChangeRequest::Cancel).await {
        assert!(e.contains("not committed yet"), "{e}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let undone = |g: &Growing| (0..3).all(|m| g.layout(m).is_some_and(|l| l.change.is_none()));
    g.cluster.wait("it is undone", |_| undone(&g)).await;

    g.stop(0).await;
    let leader = |c: &Cluster| [1, 2].into_iter().find(|&m| c.has_quorum(m));
    g.cluster
        .wait("another member leads", |c| leader(c).is_some())
        .await;
    g.start(settings_of(0));
    g.world.lagging.lock().unwrap().clear();
    let first = leader(&g.cluster).unwrap();
    data.store(101, Ordering::Relaxed);
    // The leader answers only when nothing is under way, and members still come back.
    let ask = async || loop {
        for m in 0..3 {
            g.cluster.group(m).measurement.forget();
        }
        let answer = g.cluster.group(first).request(ChangeRequest::Grow).await;
        match answer {
            Err(e) if e.contains("not committed yet") || e.contains(UNMEASURED) => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            answer => return answer,
        }
    };
    let refused = ask().await.unwrap_err();
    assert!(refused.contains("member 0 needs 101"), "{refused}");
    data.store(100, Ordering::Relaxed);
    ask().await.unwrap();
    g.cluster.wait("it grew", |_| g.grown(&[0, 1, 2])).await;
    g.assert_grown(first);
}

/// M3: once the cluster grew, `NANOBPMN_GROW` can be unset. An emptied member then
/// starts with the settings of an ordinary one, and still has no vote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_emptied_member_without_the_grow_setting_has_no_vote() {
    let mut g = Growing::new();
    for m in 0..3 {
        g.start(growing(m));
    }
    g.cluster
        .wait("the cluster grew", |_| g.grown(&[0, 1, 2]))
        .await;
    for m in 0..3 {
        g.stop(m).await;
    }
    for m in [1, 2] {
        g.cluster.empty(m);
        let mut emptied = settings(3, &[], m);
        emptied.directory_id = format!("emptied-{m}");
        // It answers, but has not asked anyone yet.
        g.cluster.open(emptied);
        for sender in 0..3 {
            assert!(!g.cluster.group(m).admits_partitions(sender));
        }
    }
    g.start(growing(0));
    for m in [1, 2] {
        g.cluster.run(m);
        g.cluster
            .wait("it knows that it is out", |c| {
                let status = c.group(m).status().to_string();
                status.contains("another data directory")
            })
            .await;
        assert!(g.cluster.is_out(m));
        for sender in 0..3 {
            assert!(!g.cluster.group(m).admits_partitions(sender));
        }
    }
}

/// An ordinary cluster serves without its layout (V5). A member answers another one
/// as soon as that one said that it knows of no growth.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_of_an_ordinary_cluster_votes_before_the_layout_exists() {
    let mut c = Cluster::new(3, &[]);
    let group = c.open(settings(3, &[], 1));
    assert!(!group.admits_partitions(0));
    c.start(0);
    c.wait("member 0 introduced itself", |_| group.admits_partitions(0))
        .await;
    assert!(!group.admits_partitions(2), "member 2 is down");
    assert!(group.store.record().is_none());
    // A member with an older release cannot know of a growth.
    group.origin.note_no_layout(2);
    assert!(group.admits_partitions(2));
}

/// M3: a member that runs in memory has no layout file, and starts without its log
/// each time. So it has no vote in a cluster that grew, and one in any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_in_memory_votes_only_in_a_cluster_that_did_not_grow() {
    let watch = |c: &Cluster| OriginWatch::new(1, 3, Arc::new(From(c.wire.clone())));
    let mut g = Growing::new();
    for m in 0..3 {
        g.start(growing(m));
    }
    g.cluster
        .wait("the cluster grew", |_| g.grown(&[0, 1, 2]))
        .await;
    g.stop(1).await;
    let member = watch(&g.cluster);
    assert!(!member.admits_partitions(2), "it has not asked yet");
    member.step().await;
    for sender in 0..3 {
        assert!(!member.admits_partitions(sender));
    }
    // One member that knows of the growth outweighs one that does not.
    member.origin().note_no_layout(2);
    assert!(!member.admits_partitions(2));

    let mut c = Cluster::new(3, &[]);
    c.start(0);
    let member = watch(&c);
    member.step().await;
    assert!(member.admits_partitions(0));
    assert!(!member.admits_partitions(2), "member 2 is down");
}
