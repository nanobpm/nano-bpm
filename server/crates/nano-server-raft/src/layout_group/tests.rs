use std::collections::BTreeMap;

use nano_server_runtime::cluster::ClusterSettings;

use super::*;

mod formation_model;
mod grow;

fn settings(nodes: u32, observers: &[u32], member: u32) -> LayoutSettings {
    LayoutSettings {
        cluster_id: "cluster".into(),
        directory_id: format!("dir-{member}"),
        replication_mode: "leader-durable".into(),
        topology: Topology::genesis(ClusterSettings {
            node_id: member,
            peers: (0..nodes)
                .map(|i| format!("http://n{i}.example.com"))
                .collect(),
            num_partitions: 3,
            replication_factor: 2,
            observers: observers.to_vec(),
        }),
        differences: Vec::new(),
        blocked: Arc::new(|| None),
        growing: false,
        searchable: true,
        history_sink: false,
        resources: Arc::new(|| Ok(Resources::default())),
    }
}

fn directories(nodes: u32) -> Vec<String> {
    (0..nodes).map(|i| format!("dir-{i}")).collect()
}

pub(super) fn record(nodes: u32) -> Genesis {
    settings(nodes, &[], 0)
        .genesis(&directories(nodes), |_| true)
        .unwrap()
}

pub(super) fn leader(term: u64, node: NodeId) -> alias::CommittedLeaderIdOf<LayoutConfig> {
    openraft::vote::RaftLeaderId::new(term, node)
}

/// The members of one process. A member that is not in the map is down. Like a
/// WebSocket link with the smallest size limit, it drops a larger message.
#[derive(Default)]
struct Wire(
    Mutex<BTreeMap<u32, Arc<LayoutGroup>>>,
    /// A request that reaches this member right after its next answer.
    Mutex<Option<(u32, Value)>>,
);

struct From(Arc<Wire>);

impl LayoutTransport for From {
    fn request(
        &self,
        target: u32,
        request: Value,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Value, AskError>> {
        let group = self.0.0.lock().unwrap().get(&target).cloned();
        let send = async move {
            let group = group.ok_or("down")?;
            let fits = |message: &Value| message.to_string().len() < MIN_CLUSTER_WS_MESSAGE_BYTES;
            if !fits(&request) {
                return Err("the request is too large".into());
            }
            let answer = tokio::time::timeout(timeout, group.handle(request))
                .await
                .map_err(|e| e.to_string())?;
            let late = self.0.1.lock().unwrap().take_if(|(to, _)| *to == target);
            if let Some((_, late)) = late {
                group.handle(late).await?;
            }
            answer.and_then(|a| {
                fits(&a)
                    .then_some(a)
                    .ok_or("the answer is too large".into())
            })
        };
        Box::pin(async move { send.await.map_err(AskError::Failed) })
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
        self.open(settings);
        self.run(member);
    }

    /// Lets an open member take its own steps.
    fn run(&mut self, member: u32) {
        let group = self.group(member);
        self.tasks
            .insert(member, tokio::spawn(async move { group.run().await }));
    }

    /// A member that answers requests, but takes no step of its own.
    fn open(&self, settings: LayoutSettings) -> Arc<LayoutGroup> {
        self.open_with(settings, None)
    }

    fn open_with(
        &self,
        settings: LayoutSettings,
        partitions: Option<Arc<dyn PartitionMembers>>,
    ) -> Arc<LayoutGroup> {
        let member = settings.topology.node_id;
        let dir = self.root.path().join(member.to_string());
        std::fs::create_dir_all(&dir).unwrap();
        LayoutStore::create(&dir, &settings.directory_id).unwrap();
        let store = LayoutStore::open(&dir).unwrap().unwrap();
        let mut group = LayoutGroup::new(settings, store, Arc::new(From(self.wire.clone())));
        if let Some(partitions) = partitions {
            group = group.with_partitions(partitions);
        }
        let group = Arc::new(group);
        self.wire.0.lock().unwrap().insert(member, group.clone());
        group
    }

    async fn stop(&mut self, member: u32) {
        if let Some(task) = self.tasks.remove(&member) {
            task.abort();
        }
        let group = self.wire.0.lock().unwrap().remove(&member).unwrap();
        if let Some(raft) = group.raft.get() {
            raft.shutdown().await.unwrap();
        }
        group.store.end_writes();
    }

    fn empty(&self, member: u32) {
        std::fs::remove_dir_all(self.root.path().join(member.to_string())).unwrap();
    }

    /// Stops `member`, empties its directory and opens it again, with a new
    /// directory id.
    async fn lose_disk(&mut self, member: u32) {
        self.stop(member).await;
        self.empty(member);
        let mut emptied = settings(self.nodes, &self.observers, member);
        emptied.directory_id = "emptied".into();
        self.open(emptied);
    }

    /// The [`Hello`] that `member` sends now.
    fn hello_of(&self, member: u32) -> Value {
        to_wire(&LayoutRequest::Hello(self.group(member).hello())).unwrap()
    }

    /// Whether `member` has no part in the group: no Raft node and no layout.
    fn is_out(&self, member: u32) -> bool {
        let group = self.group(member);
        group.raft.get().is_none() && group.store.layout().is_none()
    }

    fn group(&self, member: u32) -> Arc<LayoutGroup> {
        self.wire.0.lock().unwrap()[&member].clone()
    }

    /// Whether `member` leads and a quorum confirmed it a moment ago.
    fn has_quorum(&self, member: u32) -> bool {
        let status = self.group(member).status();
        status["leader"] == member
            && status["millisSinceQuorumAck"]
                .as_u64()
                .is_some_and(|ms| ms < 3000)
    }

    /// The newest layout version any member stored.
    fn newest_version(&self) -> u64 {
        let all = self.wire.0.lock().unwrap();
        let versions = all.values().filter_map(|g| Some(g.store.layout()?.version));
        versions.max().unwrap_or(0)
    }

    /// Fails after 30 s without a new layout version. A limit on the whole wait
    /// would measure the disk instead: a grow syncs about 30 versions, one after
    /// the other, while other clusters of the same test sync theirs.
    async fn wait(&self, what: &str, done: impl Fn(&Self) -> bool) {
        let mut newest = self.newest_version();
        let mut idle = 0;
        while idle < 600 {
            if done(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            let now = self.newest_version();
            idle = if now > newest { 0 } else { idle + 1 };
            newest = newest.max(now);
        }
        let all: Vec<_> = self.wire.0.lock().unwrap().values().cloned().collect();
        let all: Vec<_> = all.iter().map(|g| g.status()).collect();
        panic!("timed out: {what}: {all:#?}");
    }

    /// Every member in `members` has the layout on disk, and answers with it (the
    /// file is replaced first).
    fn stored(&self, members: &[u32]) -> bool {
        members.iter().all(|&m| {
            if self.group(m).store.layout().is_none() {
                return false;
            }
            let dir = self.root.path().join(m.to_string());
            LayoutStore::open(&dir)
                .unwrap()
                .is_some_and(|s| s.layout().is_some())
        })
    }
}

/// A member that is started again must not meet a write of its former self.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_member_writes_no_more() {
    let mut c = Cluster::new(1, &[]);
    let store = c.open(settings(1, &[], 0)).store.clone();
    let (turn, waits) = std::sync::mpsc::channel();
    let write = tokio::spawn(async move { store.slow_write(waits).await });
    c.stop(0).await;
    turn.send(()).unwrap();
    write.await.unwrap();
    let again = LayoutStore::open(&c.root.path().join("0"))
        .unwrap()
        .unwrap();
    assert_eq!(again.check_owner(Some("dir-0")), Ok(()));
}

#[test]
fn the_record_is_genesis_with_at_most_five_voters() {
    let r = settings(8, &[1, 7], 0)
        .genesis(&directories(8), |_| true)
        .and_then(|r| r.layout())
        .unwrap();
    assert_eq!((r.generation, r.version), (1, 1));
    assert_eq!(r.layout_voters, [0, 2, 3, 4, 5]);
    assert_eq!(r.partitions[0].voters, [0, 2]);
    assert_eq!(r.partitions[0].learners, [1, 7]);
    assert_eq!(r.members[7].role, MemberRole::Observer);
    assert!(
        settings(3, &[], 0)
            .genesis(&directories(2), |_| true)
            .is_none()
    );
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
    for (voters, possible) in [
        (vec![0, 2], true),
        (vec![0], false),
        (vec![2, 0], false),
        (vec![0, 3], false),
    ] {
        let mut other = r.clone();
        other.layout_voters = voters.clone();
        let objection = settings(3, &[], 1).objection(&other);
        assert_eq!(objection.is_none(), possible, "{voters:?}");
    }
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
    let expected = settings(7, &[1], 0)
        .genesis(&directories(7), |_| true)
        .and_then(|r| r.layout());
    assert!(expected.is_some());
    for m in all {
        assert_eq!(c.group(m).store.layout(), expected, "member {m}");
    }
}

/// A layout much larger than one message still reaches every member.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_layout_larger_than_a_message_is_stored() {
    let mut c = Cluster::new(3, &[]);
    for m in 0..3 {
        let mut s = settings(3, &[], m);
        s.topology.num_partitions = 10_000;
        c.start_with(s);
    }
    c.wait("all store the layout", |c| c.stored(&[0, 1, 2]))
        .await;
    let layout = c.group(2).store.layout().unwrap();
    assert_eq!(layout.partitions.len(), 10_000);
    assert!(serde_json::to_string(&layout).unwrap().len() > MIN_CLUSTER_WS_MESSAGE_BYTES);
}

/// A member that accepts every append and records how many entries it got.
#[derive(Default)]
struct Accepts(Mutex<Vec<usize>>);

impl LayoutTransport for Accepts {
    fn request(
        &self,
        _target: u32,
        request: Value,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<Value, AskError>> {
        assert!(request.to_string().len() < MIN_CLUSTER_WS_MESSAGE_BYTES);
        let LayoutRequest::Raft { message, .. } = serde_json::from_value(request).unwrap() else {
            panic!("no Raft message");
        };
        let RaftMessage::Append(rpc) = message else {
            panic!("no append");
        };
        self.0.lock().unwrap().push(rpc.entries.len());
        Box::pin(async {
            to_wire(&AppendEntriesResponse::<LayoutConfig>::Success).map_err(AskError::Failed)
        })
    }
}

/// Of entries that are too large together only the first ones are sent, and only
/// those count as stored. A message that cannot be made smaller is not sent.
#[tokio::test]
async fn no_message_is_over_the_limit() {
    let member = Arc::new(Accepts::default());
    let connection = |nodes| Connection {
        transport: member.clone(),
        group: record(nodes).group_id(),
        target: 1,
    };
    let id = |index| alias::LogIdOf::<LayoutConfig>::new(leader(1, 0), index);
    let append = |nodes, entries: u64| AppendEntriesRequest {
        vote: openraft::alias::VoteOf::<LayoutConfig>::new(1, 0),
        prev_log_id: None,
        entries: (0..entries)
            .map(|index| openraft::Entry {
                log_id: id(index),
                payload: openraft::EntryPayload::Normal(LayoutEntry::Genesis(record(nodes))),
            })
            .collect(),
        leader_commit: None,
    };
    let option = || RPCOption::new(Duration::from_secs(1));
    let sent = connection(100)
        .append_entries(append(100, 2), option())
        .await;
    assert_eq!(sent.unwrap(), Ok(Some(id(1))));
    let sent = connection(100)
        .append_entries(append(100, 100), option())
        .await;
    let got = member.0.lock().unwrap().clone();
    assert_eq!(got.len(), 2, "{got:?}");
    assert!((1..100).contains(&got[1]), "{got:?}");
    assert_eq!(sent.unwrap(), Ok(Some(id(got[1] as u64 - 1))));
    let sent = connection(10_000)
        .append_entries(append(10_000, 1), option())
        .await;
    assert!(matches!(sent, Err(RPCError::Unreachable(e)) if e.to_string().contains("limit")));
    assert_eq!(member.0.lock().unwrap().len(), 2);
}

/// A snapshot larger than one message is sent in parts and installed whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_larger_than_a_message_is_installed() {
    use openraft::RaftSnapshotBuilder;
    use openraft::storage::RaftStateMachine;

    let c = Cluster::new(3, &[]);
    let r = record(3);
    let group = c.open(settings(3, &[], 1));
    group.store.agree(r.clone()).await.unwrap();
    let mut layout = r.layout().unwrap();
    layout.members[0].address = "a".repeat(3 * MIN_CLUSTER_WS_MESSAGE_BYTES);
    let mut snapshot = group.store.clone().build_snapshot().await.unwrap();
    let log_id = alias::LogIdOf::<LayoutConfig>::new(leader(1, 0), 5);
    snapshot.meta.last_log_id = Some(log_id);
    snapshot.snapshot = Cursor::new(serde_json::to_vec(&Some(&layout)).unwrap());
    let vote = openraft::alias::VoteOf::<LayoutConfig>::new_committed(1, 0);
    let mut connection = Connection {
        transport: Arc::new(From(c.wire.clone())),
        group: r.group_id(),
        target: 1,
    };
    let never = std::future::pending();
    let option = RPCOption::new(Duration::from_secs(10));
    let sent = connection
        .full_snapshot(vote, snapshot, never, option)
        .await;
    assert_eq!(sent.unwrap().vote, vote);
    assert_eq!(group.store.layout(), Some(layout));
    let (applied, _) = group.store.clone().applied_state().await.unwrap();
    assert_eq!(applied, Some(log_id));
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
    assert!(!c.has_quorum(1));
    assert!(c.group(0).raft.get().is_none());
    assert!(c.group(0).store.record().is_none());

    c.start(2);
    for attempt in 0.. {
        if c.has_quorum(1) || c.has_quorum(2) {
            break;
        }
        assert!(attempt < 100, "1 and 2 have no leader");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(c.group(1).store.layout(), before);
}

/// A member loses its disk while the group forms. If nobody else holds the
/// record, a new one is made with the new directory. Otherwise the others form
/// the group with the first record, and the emptied member stays out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_emptied_while_the_group_forms_never_makes_a_second_layout() {
    // Who agreed to the record of member 0, and who is emptied then.
    let cases: [(Option<u32>, u32); 3] = [(None, 0), (Some(1), 0), (Some(1), 1)];
    let runs = cases.map(|(agreed, emptied)| async move {
        let mut c = Cluster::new(3, &[]);
        for m in 0..3 {
            c.open(settings(3, &[], m));
        }
        c.group(0).step().await.unwrap_err();
        let first = c.group(0).store.record().unwrap();
        assert!((1..3).all(|m| c.group(m).store.record().is_none()));
        if let Some(m) = agreed {
            c.group(m).handle(c.hello_of(0)).await.unwrap();
            assert_eq!(c.group(m).store.record().as_ref(), Some(&first));
        }
        c.lose_disk(emptied).await;
        for m in 0..3 {
            c.run(m);
        }
        let (members, record) = if agreed.is_some() {
            let others: Vec<u32> = (0..3).filter(|&m| m != emptied).collect();
            (others, first)
        } else {
            let mut second = first;
            second.members[0].directory_id = "emptied".into();
            (vec![0, 1, 2], second)
        };
        c.wait("the group is complete", |c| c.stored(&members))
            .await;
        for &m in &members {
            assert_eq!(c.group(m).store.layout(), record.layout(), "member {m}");
        }
        if agreed.is_some() {
            c.wait("the emptied member knows it is out", |c| {
                c.group(emptied).status()["waitingFor"]
                    .as_str()
                    .is_some_and(|w| w.contains("another data directory"))
            })
            .await;
            assert!(c.is_out(emptied));
            assert!(c.group(emptied).store.record().is_none());
        }
    });
    futures_util::future::join_all(runs).await;
}

/// Member 0 made a record, lost its disk and made another one, and only then the
/// `Hello` with the first record arrives. Members 1 and 2 get the two in every
/// order. One record is committed, by the members that agreed to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_hello_never_commits_a_second_layout() {
    let orders = [[false, false], [false, true], [true, false], [true, true]];
    let runs = orders.map(|old_first| async move {
        let mut c = Cluster::new(3, &[]);
        for m in 0..3 {
            c.open(settings(3, &[], m));
        }
        c.group(0).step().await.unwrap_err();
        let old = (c.hello_of(0), c.group(0).store.record().unwrap());
        c.lose_disk(0).await;
        c.group(0).step().await.unwrap_err();
        let new = (c.hello_of(0), c.group(0).store.record().unwrap());
        assert_ne!(old.1, new.1);

        let mut agreed = vec![new.1.clone()];
        for (m, old_first) in (1..).zip(old_first) {
            let (first, second) = if old_first {
                (&old, &new)
            } else {
                (&new, &old)
            };
            for (hello, _) in [first, second] {
                c.group(m).handle(hello.clone()).await.unwrap();
            }
            assert_eq!(c.group(m).store.record().as_ref(), Some(&first.1));
            agreed.push(first.1.clone());
        }
        let committed = if old_first == [true, true] {
            old.1
        } else {
            new.1
        };
        for m in 0..3 {
            c.run(m);
        }
        let (members, out): (Vec<u32>, Vec<u32>) =
            (0u32..3).partition(|&m| agreed[m as usize] == committed);
        c.wait("the group is complete", |c| c.stored(&members))
            .await;
        for m in members {
            assert_eq!(c.group(m).store.layout(), committed.layout(), "member {m}");
        }
        for m in out {
            c.group(m).step().await.unwrap_err();
            assert!(c.is_out(m), "member {m}");
            assert_eq!(
                c.group(m).store.record().as_ref(),
                Some(&agreed[m as usize])
            );
        }
    });
    futures_util::future::join_all(runs).await;
}

/// Member 1 agrees to an old record right after it answered that it holds none.
/// Member 0 must not make another record from that answer: while it waits for the
/// others, the old one can be committed.
#[tokio::test]
async fn no_record_is_made_from_an_answer_that_is_out_of_date() {
    let mut c = Cluster::new(3, &[]);
    for m in 0..3 {
        c.open(settings(3, &[], m));
    }
    c.group(0).step().await.unwrap_err();
    let old = c.group(0).store.record();
    let hello = c.hello_of(0);
    c.lose_disk(0).await;
    *c.wire.1.lock().unwrap() = Some((1, hello));
    c.group(0).step().await.unwrap_err();
    assert_eq!(c.group(1).store.record(), old);
    assert_eq!(c.group(0).store.record(), None);
}

/// Adoption: no layout is made while a member has other settings, because the
/// members then place partitions differently. The reason names the setting, and
/// a corrected member completes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_member_with_other_settings_blocks_the_layout() {
    type Change = fn(&mut LayoutSettings);
    let change: [(&str, u32, Change); 5] = [
        ("NANOBPMN_PARTITIONS is 3 here and 9 there", 2, |s| {
            s.topology.num_partitions = 9;
        }),
        ("NANOBPMN_RF is 2 here and 3 there", 1, |s| {
            s.topology.replication_factor = 3;
        }),
        ("NANOBPMN_REPLICATION is leader-durable here", 2, |s| {
            s.replication_mode = "quorum".into();
        }),
        ("NANOBPMN_OBSERVERS is empty here and 2 there", 2, |s| {
            s.topology.observers = vec![2];
        }),
        ("NANOBPMN_NODES is not the same list", 2, |s| {
            s.topology.peers[1] = "http://moved.example.com".into();
        }),
    ];
    for (reason, member, change) in change {
        let mut c = Cluster::new(3, &[]);
        let mut other = settings(3, &[], member);
        change(&mut other);
        c.start_with(other);
        c.start(0);
        c.start(3 - member);
        c.wait(reason, |c| {
            c.group(0).status()["waitingFor"]
                .as_str()
                .is_some_and(|w| w.contains(reason) && w.contains(&format!("member {member}")))
        })
        .await;
        assert!((0..3).all(|m| c.group(m).store.record().is_none()));
        c.stop(member).await;
        c.start(member);
        c.wait("all store the layout", |c| c.stored(&[0, 1, 2]))
            .await;
    }
}

/// A member can hold the layout back, for example a promoted observer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_member_holds_the_layout_back() {
    let mut c = Cluster::new(3, &[2]);
    let blocked = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let mut observer = settings(3, &[2], 2);
    let flag = blocked.clone();
    observer.blocked = Arc::new(move || {
        flag.load(std::sync::atomic::Ordering::SeqCst)
            .then(|| "it was promoted".into())
    });
    c.start_with(observer);
    c.start(0);
    c.start(1);
    c.wait("0 says who blocks it", |c| {
        c.group(0).status()["waitingFor"] == "member 2: it was promoted"
    })
    .await;
    assert!((0..3).all(|m| c.group(m).store.record().is_none()));
    blocked.store(false, std::sync::atomic::Ordering::SeqCst);
    c.wait("all store the layout", |c| c.stored(&[0, 1, 2]))
        .await;
}

/// Member 0 asks for votes and is gone before it replicates anything. The two
/// that stored its vote still know the voters, also after a restart, and elect
/// a leader without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_group_forms_when_the_first_candidate_dies_after_its_votes() {
    let mut c = Cluster::new(3, &[]);
    let r = record(3);
    let request = serde_json::to_value(LayoutRequest::Raft {
        group: r.group_id(),
        message: RaftMessage::Vote(VoteRequest::new(
            openraft::alias::VoteOf::<LayoutConfig>::new(1, 0),
            Some(openraft::alias::LogIdOf::<LayoutConfig>::new(
                openraft::vote::RaftLeaderId::new(0, 0),
                0,
            )),
        )),
    })
    .unwrap();
    for m in [1, 2] {
        let group = c.open(settings(3, &[], m));
        group.store.agree(r.clone()).await.unwrap();
        let answer = group.handle(request.clone()).await.unwrap();
        assert_eq!(answer["vote_granted"], true, "{answer}");
    }
    for m in [1, 2] {
        c.stop(m).await;
        c.start(m);
    }
    c.wait("1 and 2 store the layout", |c| c.stored(&[1, 2]))
        .await;
}

/// The leader loses its quorum before version 1 commits. However often it tries,
/// also with a stalled Raft node and after a restart, its log keeps one version 1,
/// which commits when the quorum is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_quorum_proposes_the_first_layout_once() {
    let mut c = Cluster::new(3, &[]);
    let r = record(3);
    for m in 0..3 {
        let group = c.open(settings(3, &[], m));
        group.store.agree(r.clone()).await.unwrap();
    }
    c.group(0).raft(&r).await.unwrap();
    c.wait("0 leads", |c| c.has_quorum(0)).await;
    c.stop(1).await;
    c.stop(2).await;

    // Within the leader lease: openraft 0.10 refuses a proposal after it.
    c.group(0).step().await.unwrap_err();
    assert_eq!(c.group(0).store.genesis_entries(), 1);

    // While the Raft node is stalled, a proposal would only wait in its queue.
    let (resume, stalled) = std::sync::mpsc::channel::<()>();
    let raft = c.group(0).raft.get().unwrap().clone();
    let stall = tokio::spawn(async move { raft.with_raft_state(move |_| stalled.recv()).await });
    for _ in 0..2 {
        c.group(0).step().await.unwrap_err();
    }
    resume.send(()).unwrap();
    stall.await.unwrap().unwrap().unwrap();

    c.group(0).step().await.unwrap_err();
    let log = c.group(0).store.log_len();
    for _ in 0..2 {
        c.group(0).step().await.unwrap_err();
    }
    assert_eq!(c.group(0).store.genesis_entries(), 1);
    assert_eq!(c.group(0).store.log_len(), log);

    let term = c.group(0).status()["term"].as_u64().unwrap();
    c.stop(0).await;
    c.open(settings(3, &[], 0));
    c.group(0).raft(&r).await.unwrap();
    // It waits for its election timer: another member may lead by now (#4156).
    let raft = c.group(0).raft.get().unwrap().clone();
    let started = raft.with_raft_state(|s| s.vote_ref().leader_id.term).await;
    assert_eq!(started.unwrap(), term, "campaigned as it started");
    c.wait("0 campaigns again", |c| {
        c.group(0).status()["term"].as_u64() > Some(term)
    })
    .await;
    c.group(0).step().await.ok();
    assert_eq!(c.group(0).store.genesis_entries(), 1);
    assert_eq!(c.group(0).store.log_len(), log);

    c.stop(0).await;
    for m in 0..3 {
        c.start(m);
    }
    c.wait("all store the layout", |c| c.stored(&[0, 1, 2]))
        .await;
    assert_eq!(c.group(0).store.genesis_entries(), 1);
}

/// A member accepts exactly the voters that some agreeing majority gives, for
/// every set of agreeing members of an 8-member cluster with one observer.
#[test]
fn every_choice_of_first_voters_is_accepted() {
    let mut made = 0;
    for mask in 0u32..1 << 8 {
        let agrees = |id: u32| mask & (1 << id) != 0;
        let Some(r) = settings(8, &[1], 0).genesis(&directories(8), agrees) else {
            continue;
        };
        made += 1;
        assert!(r.layout_voters.iter().all(|&v| v != 1 && agrees(v)));
        assert_eq!(settings(8, &[1], 6).objection(&r), None, "{mask:b}");
    }
    assert!(made > 0);
}

/// #4337: a finished step answers `null`, which the peer link carries as a frame
/// without a body. That is a success.
#[test]
fn an_answer_without_a_body_is_a_success() {
    let answer = |status, body| read_answer(1, PeerResult { status, body });
    assert_eq!(answer(200, None), Ok(Value::Null));
    assert_eq!(answer(200, Some(json!(1))), Ok(json!(1)));
    assert!(answer(503, None).is_err());
}
