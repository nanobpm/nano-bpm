use std::collections::BTreeMap;

use super::*;

fn settings(nodes: u32, observers: &[u32], member: u32) -> LayoutSettings {
    LayoutSettings {
        cluster_id: "cluster".into(),
        directory_id: format!("dir-{member}"),
        replication_mode: "leader-durable".into(),
        topology: Topology {
            node_id: member,
            peers: (0..nodes)
                .map(|i| format!("http://n{i}.example.com"))
                .collect(),
            num_partitions: 3,
            replication_factor: 2,
            observers: observers.to_vec(),
        },
    }
}

fn directories(nodes: u32) -> Vec<String> {
    (0..nodes).map(|i| format!("dir-{i}")).collect()
}

pub(super) fn record(nodes: u32) -> ClusterLayout {
    settings(nodes, &[], 0)
        .genesis(&directories(nodes))
        .unwrap()
}

/// The members of one process. A member that is not in the map is down.
#[derive(Default)]
struct Wire(Mutex<BTreeMap<u32, Arc<LayoutGroup>>>);

struct From(Arc<Wire>);

impl LayoutTransport for From {
    fn request(
        &self,
        target: u32,
        request: Value,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Value, String>> {
        let group = self.0.0.lock().unwrap().get(&target).cloned();
        Box::pin(async move {
            let group = group.ok_or("down")?;
            tokio::time::timeout(timeout, group.handle(request))
                .await
                .map_err(|e| e.to_string())?
        })
    }
}

struct Cluster {
    root: tempfile::TempDir,
    nodes: u32,
    observers: Vec<u32>,
    wire: Arc<Wire>,
    tasks: BTreeMap<u32, tokio::task::JoinHandle<()>>,
}

impl Cluster {
    fn new(nodes: u32, observers: &[u32]) -> Self {
        Self {
            root: tempfile::tempdir().unwrap(),
            nodes,
            observers: observers.to_vec(),
            wire: Arc::default(),
            tasks: BTreeMap::new(),
        }
    }

    fn start(&mut self, member: u32) {
        self.start_with(settings(self.nodes, &self.observers, member));
    }

    fn start_with(&mut self, settings: LayoutSettings) {
        let member = settings.topology.node_id;
        let dir = self.root.path().join(member.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        LayoutStore::create(&dir).unwrap();
        let store = LayoutStore::open(&dir).unwrap().unwrap();
        let group = Arc::new(LayoutGroup::new(
            settings,
            store,
            Arc::new(From(self.wire.clone())),
        ));
        self.wire.0.lock().unwrap().insert(member, group.clone());
        self.tasks
            .insert(member, tokio::spawn(async move { group.run().await }));
    }

    async fn stop(&mut self, member: u32) {
        self.tasks.remove(&member).unwrap().abort();
        let group = self.wire.0.lock().unwrap().remove(&member).unwrap();
        if let Some(raft) = group.raft.get() {
            raft.shutdown().await.unwrap();
        }
    }

    fn empty(&self, member: u32) {
        std::fs::remove_dir_all(self.root.path().join(member.to_string())).unwrap();
    }

    fn group(&self, member: u32) -> Arc<LayoutGroup> {
        self.wire.0.lock().unwrap()[&member].clone()
    }

    /// Whether `member` leads and a quorum confirms it.
    async fn has_quorum(&self, member: u32) -> bool {
        let group = self.group(member);
        let Some(raft) = group.raft.get() else {
            return false;
        };
        let confirmed = tokio::time::timeout(Duration::from_secs(3), raft.ensure_linearizable());
        matches!(confirmed.await, Ok(Ok(_)))
    }

    async fn wait(&self, what: &str, done: impl Fn(&Self) -> bool) {
        for _ in 0..600 {
            if done(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let all: Vec<_> = self.wire.0.lock().unwrap().values().cloned().collect();
        let all: Vec<_> = all.iter().map(|g| g.status()).collect();
        panic!("timed out: {what}: {all:#?}");
    }

    /// Every member in `members` has the layout on disk.
    fn stored(&self, members: &[u32]) -> bool {
        members.iter().all(|&m| {
            let dir = self.root.path().join(m.to_string());
            LayoutStore::open(&dir)
                .unwrap()
                .is_some_and(|s| s.layout().is_some())
        })
    }
}

#[test]
fn the_record_is_genesis_with_at_most_five_voters() {
    let r = settings(8, &[1, 7], 0).genesis(&directories(8)).unwrap();
    assert_eq!((r.generation, r.version), (1, 1));
    assert_eq!(r.layout_voters, [0, 2, 3, 4, 5]);
    assert_eq!(r.partitions[0].voters, [0, 2]);
    assert_eq!(r.partitions[0].learners, [1, 7]);
    assert_eq!(r.members[7].role, MemberRole::Observer);
    assert!(settings(3, &[], 0).genesis(&directories(2)).is_none());
}

#[test]
fn a_member_agrees_only_to_its_own_settings_and_directory() {
    let r = record(3);
    assert_eq!(settings(3, &[], 1).objection(&r), None);
    let mut other = settings(3, &[], 1);
    other.directory_id = "emptied".into();
    assert!(other.objection(&r).unwrap().contains("data directory"));
    let mut other = settings(3, &[], 1);
    other.topology.num_partitions = 4;
    assert!(other.objection(&r).unwrap().contains("settings"));
    let mut fewer = r;
    fewer.layout_voters = vec![0];
    assert!(settings(3, &[], 1).objection(&fewer).is_some());
}

/// Five voters, and learners for the rest, observers included. All have the
/// same layout on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_member_stores_the_same_first_layout() {
    let mut c = Cluster::new(7, &[1]);
    for m in 0..7 {
        c.start(m);
    }
    let all: Vec<u32> = (0..7).collect();
    c.wait("all store the layout", |c| c.stored(&all)).await;
    c.wait("all learners joined", |c| {
        let s = c.group(6).status();
        s["voters"] == json!([0, 2, 3, 4, 5]) && s["learners"] == json!([1, 6])
    })
    .await;
    let expected = settings(7, &[1], 0).genesis(&directories(7));
    for m in all {
        assert_eq!(c.group(m).store.layout(), expected, "member {m}");
    }
}

/// No group before every member answered: the record needs their directories.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_that_never_started_is_waited_for() {
    let mut c = Cluster::new(3, &[]);
    c.start(0);
    c.start(1);
    c.wait("member 0 waits for 2", |c| {
        c.group(0).status()["waitingFor"] == "members [2] have not answered"
    })
    .await;
    assert!(c.group(0).store.record().is_none());
    c.start(2);
    c.wait("all store the layout", |c| c.stored(&[0, 1, 2]))
        .await;
}

/// The vote and the layout survive a restart of all members, and one member may
/// be down. An emptied one neither votes nor gets a second layout made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_group_survives_restarts_and_an_emptied_member_stays_out() {
    let mut c = Cluster::new(3, &[]);
    for m in 0..3 {
        c.start(m);
    }
    c.wait("all store the layout", |c| c.stored(&[0, 1, 2]))
        .await;
    let before = c.group(1).store.layout();
    for m in 0..3 {
        c.stop(m).await;
    }
    // The first member, which would propose, loses its disk.
    c.empty(0);
    let mut emptied = settings(3, &[], 0);
    emptied.directory_id = "emptied".into();
    c.start_with(emptied);
    c.start(1);
    c.wait("the emptied member knows it is out", |c| {
        c.group(0).status()["waitingFor"]
            .as_str()
            .is_some_and(|w| w.contains("another data directory"))
    })
    .await;
    // Two of three voters are up, but one of them may not vote. (A restarted
    // leader still calls itself the leader, so ask for a quorum.)
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(!c.has_quorum(1).await);
    assert!(c.group(0).raft.get().is_none());
    assert!(c.group(0).store.record().is_none());

    c.start(2);
    for attempt in 0.. {
        if c.has_quorum(1).await || c.has_quorum(2).await {
            break;
        }
        assert!(attempt < 100, "1 and 2 have no leader");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(c.group(1).store.layout(), before);
}

/// A member with other settings holds the record back only for itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_with_other_settings_does_not_agree() {
    let mut c = Cluster::new(3, &[]);
    c.start(0);
    c.start(1);
    let mut other = settings(3, &[], 2);
    other.topology.num_partitions = 9;
    c.start_with(other);
    c.wait("0 and 1 store the layout", |c| c.stored(&[0, 1]))
        .await;
    c.wait("2 says why it does not", |c| {
        c.group(2).status()["waitingFor"]
            .as_str()
            .is_some_and(|w| w.contains("settings"))
    })
    .await;
    assert!(!c.stored(&[2]));
}
