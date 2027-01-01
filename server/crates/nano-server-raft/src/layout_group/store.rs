//! The layout group's durable state: one small file, replaced as a whole.
//!
//! The file holds the vote, the log and the applied layout, so one rename makes
//! each change durable and nothing can disagree after a crash. The group writes
//! a few entries per layout change, so rewriting the file costs nothing.
//!
//! After a failed write it is unknown what the disk holds. The store then
//! refuses every later write, which stops the group on this member.

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use nano_server_runtime::cluster_layout::StartDecision;
use nano_server_storage::basecopy_transfer::write_atomic_proven;
use openraft::storage::{EntryResponder, IOFlushed, RaftLogStorage, RaftStateMachine};
use openraft::{LogState, OptionalSend, RaftLogReader, RaftSnapshotBuilder, RaftTypeConfig, alias};
use serde::{Deserialize, Serialize};

use super::{ClusterLayout, Genesis, LayoutConfig, LayoutEntry};
use crate::raft::NodeId;

/// The layout file in a member's data directory.
pub const LAYOUT_FILE: &str = "layout.json";

/// Debug hook (#4848): when set to `1`/`true`, this process parks in the first
/// write that brings the layout file to one of the [`LAYOUT_MILESTONES`]. The change is
/// on disk then, and nothing else knows it: no answer is sent and the state in
/// memory is the old one. The process logs [`DEBUG_LAYOUT_PARKED_LINE`] with the
/// milestone, and writes the file no more until it is killed. Off (unset) by
/// default; never set it in production.
pub const DEBUG_PARK_LAYOUT_ENV: &str = "NANOBPMN_DEBUG_PARK_LAYOUT_WRITE";

/// The start of the log line of a parked write. The milestone follows.
pub const DEBUG_LAYOUT_PARKED_LINE: &str = "debug: cluster layout write parked at milestone ";

/// The steps of the first layout that a member writes to its disk, in the order in
/// which it reaches them: the record it agreed to, the first membership, its first
/// vote, version 1 in the log, and version 1 committed.
pub const LAYOUT_MILESTONES: [&str; 5] = ["record", "membership", "vote", "genesis", "layout"];

/// The only file format this release reads and writes.
const FORMAT: u32 = 1;

type Entry = <LayoutConfig as RaftTypeConfig>::Entry;
type EntryPayload = alias::EntryPayloadOf<LayoutConfig>;
type LogId = alias::LogIdOf<LayoutConfig>;
type Membership = alias::MembershipOf<LayoutConfig>;
type Snapshot = alias::SnapshotOf<LayoutConfig, Cursor<Vec<u8>>>;
type SnapshotMeta = alias::SnapshotMetaOf<LayoutConfig>;
type StoredMembership = alias::StoredMembershipOf<LayoutConfig>;
type Vote = alias::VoteOf<LayoutConfig>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", bound = "")]
struct Doc {
    format: u32,
    /// The data directory this file was made in (`node-identity.json`). The vote
    /// and the log are of that member alone, while the record names all members,
    /// so only this says whose file it is.
    directory_id: String,
    /// What this member agreed to form the group with. Written once, never
    /// replaced: that is what keeps a second group from forming.
    record: Option<Genesis>,
    vote: Option<Vote>,
    log: Vec<Entry>,
    purged: Option<LogId>,
    applied: Option<LogId>,
    membership: StoredMembership,
    /// The committed layout.
    layout: Option<ClusterLayout>,
}

impl Doc {
    fn new(directory_id: &str) -> Self {
        Self {
            format: FORMAT,
            directory_id: directory_id.into(),
            record: None,
            vote: None,
            log: Vec::new(),
            purged: None,
            applied: None,
            membership: StoredMembership::default(),
            layout: None,
        }
    }

    fn is_started(&self) -> bool {
        !self.log.is_empty() || self.purged.is_some() || self.applied.is_some()
    }

    /// Which of the [`LAYOUT_MILESTONES`] the file has reached.
    fn milestones(&self) -> [bool; LAYOUT_MILESTONES.len()] {
        [
            self.record.is_some(),
            self.is_started(),
            self.vote.is_some(),
            self.log.iter().any(is_genesis),
            self.layout.is_some(),
        ]
    }
}

/// The milestone at which the write of `after` over `before` parks, if the hook
/// is enabled by `value` ([`DEBUG_PARK_LAYOUT_ENV`]).
fn debug_park_milestone(value: Option<&str>, before: &Doc, after: &Doc) -> Option<&'static str> {
    if !matches!(value.map(str::trim), Some("1" | "true")) {
        return None;
    }
    LAYOUT_MILESTONES
        .into_iter()
        .zip(before.milestones().into_iter().zip(after.milestones()))
        .find_map(|(name, (had, has))| (has && !had).then_some(name))
}

struct Shared {
    dir: PathBuf,
    /// Held for a whole write, so writes are ordered. `true` after a failure.
    writer: Mutex<bool>,
    /// The state on disk. Locked only to clone or replace the pointer.
    doc: Mutex<Arc<Doc>>,
}

/// A handle on the layout file. Clones share it.
#[derive(Clone)]
pub struct LayoutStore(Arc<Shared>);

fn write_doc(dir: &Path, doc: &Doc) -> std::io::Result<()> {
    let bytes = serde_json::to_vec_pretty(doc).map_err(std::io::Error::other)?;
    write_atomic_proven(dir, LAYOUT_FILE, &bytes)
}

fn is_genesis(entry: &Entry) -> bool {
    matches!(entry.payload, EntryPayload::Normal(LayoutEntry::Genesis(_)))
}

impl LayoutStore {
    /// Creates the empty layout file of the data directory `directory_id` in
    /// `dir`, unless there is one.
    pub fn create(dir: &Path, directory_id: &str) -> Result<(), String> {
        if let Some(store) = Self::open(dir)? {
            return store.check_owner(Some(directory_id));
        }
        write_doc(dir, &Doc::new(directory_id))
            .map_err(|e| format!("cannot write {}: {e}", dir.join(LAYOUT_FILE).display()))
    }

    /// Opens the layout file in `dir`, or `None` when there is none. An
    /// unreadable file is an error: without its vote this member could vote
    /// twice in one term. So is a layout this release cannot run on
    /// (ADR 0076 section 7).
    pub fn open(dir: &Path) -> Result<Option<Self>, String> {
        let path = dir.join(LAYOUT_FILE);
        let unusable = |e: &dyn std::fmt::Display| {
            format!(
                "cannot read the cluster layout ({}): {e}. Do not delete the file",
                path.display()
            )
        };
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            // A symlink whose target is gone also reads as "not found".
            Err(e)
                if e.kind() == std::io::ErrorKind::NotFound
                    && std::fs::symlink_metadata(&path).is_err() =>
            {
                return Ok(None);
            }
            Err(e) => return Err(unusable(&e)),
        };
        // The format first: a later one may have other fields.
        #[derive(Deserialize)]
        struct Header {
            format: u32,
        }
        let header: Header = serde_json::from_slice(&bytes).map_err(|e| unusable(&e))?;
        if header.format != FORMAT {
            return Err(format!(
                "{} has format {}, but this release reads only format {FORMAT}. Start this node \
                 with the release that wrote it",
                path.display(),
                header.format
            ));
        }
        let doc: Doc = serde_json::from_slice(&bytes).map_err(|e| unusable(&e))?;
        if let Some(layout) = &doc.layout {
            let reason = match layout.start_decision() {
                StartDecision::Run => None,
                StartDecision::RefuseGeneration => Some("it was made by a forced recovery"),
                StartDecision::RefuseExclusion => Some("it excludes a member"),
            };
            if let Some(reason) = reason {
                return Err(format!(
                    "this release cannot run on the cluster layout in {} (generation {}, version \
                     {}): {reason}. Start this node with the release that wrote it",
                    path.display(),
                    layout.generation,
                    layout.version
                ));
            }
        }
        Ok(Some(Self(Arc::new(Shared {
            dir: dir.to_path_buf(),
            writer: Mutex::new(false),
            doc: Mutex::new(Arc::new(doc)),
        }))))
    }

    /// Refuses the file of another data directory than `directory_id`. With the
    /// vote of another member this one could vote twice in one term.
    pub fn check_owner(&self, directory_id: Option<&str>) -> Result<(), String> {
        if directory_id == Some(self.doc().directory_id.as_str()) {
            return Ok(());
        }
        Err(format!(
            "the cluster layout ({}) does not belong to the identity of this data directory \
             (node-identity.json). Restore both files from the same backup of this node",
            self.0.dir.join(LAYOUT_FILE).display()
        ))
    }

    /// Ends the writes of a stopped member, as the end of its process would. An
    /// aborted task leaves its write running, which would meet the writes of the
    /// same member once it is started again.
    #[cfg(test)]
    pub(super) fn end_writes(&self) {
        let mut failed = self.0.writer.lock().unwrap_or_else(PoisonError::into_inner);
        *failed = true;
    }

    /// A write that waits for `turn` before it changes anything.
    #[cfg(test)]
    pub(super) async fn slow_write(&self, turn: std::sync::mpsc::Receiver<()>) {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let _ = turn.recv();
            tokio::runtime::Handle::current().block_on(store.update(|doc| {
                doc.directory_id = "written after the stop".into();
                true
            }))
        })
        .await
        .unwrap()
        .unwrap_or_default();
    }

    fn doc(&self) -> Arc<Doc> {
        self.0
            .doc
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Applies `change` and returns once the result is on disk. A `change` that
    /// returns `false` changed nothing, and is not written.
    async fn update<F>(&self, change: F) -> std::io::Result<()>
    where
        F: FnOnce(&mut Doc) -> bool + Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || {
            let shared = &store.0;
            let mut failed = shared.writer.lock().unwrap_or_else(PoisonError::into_inner);
            if *failed {
                return Err(std::io::Error::other(
                    "an earlier write of the cluster layout failed; restart this node",
                ));
            }
            let before = store.doc();
            let mut next = Doc::clone(&before);
            if !change(&mut next) {
                return Ok(());
            }
            if let Err(e) = write_doc(&shared.dir, &next) {
                *failed = true;
                return Err(e);
            }
            let hook = std::env::var(DEBUG_PARK_LAYOUT_ENV).ok();
            if let Some(milestone) = debug_park_milestone(hook.as_deref(), &before, &next) {
                tracing::warn!(
                    "{DEBUG_LAYOUT_PARKED_LINE}{milestone} ({DEBUG_PARK_LAYOUT_ENV} is set)"
                );
                // Keeps the writer lock, so the file stays as it is.
                loop {
                    std::thread::park();
                }
            }
            *shared.doc.lock().unwrap_or_else(PoisonError::into_inner) = Arc::new(next);
            Ok(())
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// What this member agreed to form the group with.
    pub fn record(&self) -> Option<Genesis> {
        self.doc().record.clone()
    }

    /// Agrees to `record`, durably. Keeps an earlier record if there is one.
    pub async fn agree(&self, record: Genesis) -> std::io::Result<()> {
        self.update(move |doc| {
            if doc.record.is_some() {
                return false;
            }
            doc.record = Some(record);
            true
        })
        .await
    }

    /// Whether the log has, or had, the first membership of the group.
    pub fn is_started(&self) -> bool {
        self.doc().is_started()
    }

    /// Writes the first membership to an empty log, durably. It is the entry that
    /// `Raft::initialize` appends, so it is the same on every member.
    pub async fn start(&self, voters: BTreeSet<NodeId>) -> std::io::Result<()> {
        self.update(move |doc| {
            if doc.is_started() {
                return false;
            }
            doc.log.push(Entry {
                log_id: LogId::new(openraft::vote::RaftLeaderId::new(0, 0), 0),
                payload: EntryPayload::Membership(Membership::new_with_defaults(vec![voters], [])),
            });
            true
        })
        .await
    }

    /// Whether version 1 is in the log, committed or not.
    pub fn has_genesis(&self) -> bool {
        self.doc().log.iter().any(is_genesis)
    }

    #[cfg(test)]
    pub(super) fn genesis_entries(&self) -> usize {
        self.doc().log.iter().filter(|e| is_genesis(e)).count()
    }

    #[cfg(test)]
    pub(super) fn log_len(&self) -> usize {
        self.doc().log.len()
    }

    /// The layout this member takes its placement from: the committed one, or
    /// before that the one it agreed to, which is the same.
    pub fn placement(&self) -> Option<ClusterLayout> {
        let doc = self.doc();
        let agreed = || doc.record.as_ref().and_then(Genesis::layout);
        doc.layout.clone().or_else(agreed)
    }

    /// The committed layout, as far as this member has applied the log.
    pub fn layout(&self) -> Option<ClusterLayout> {
        self.doc().layout.clone()
    }
}

fn snapshot_of(doc: &Doc) -> std::io::Result<Snapshot> {
    let data = serde_json::to_vec(&doc.layout).map_err(std::io::Error::other)?;
    Ok(Snapshot {
        meta: SnapshotMeta {
            last_log_id: doc.applied,
            last_membership: doc.membership.clone(),
        },
        snapshot: Cursor::new(data),
    })
}

impl RaftLogReader<LayoutConfig> for LayoutStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> std::io::Result<Vec<Entry>> {
        let doc = self.doc();
        Ok(doc
            .log
            .iter()
            .filter(|e| range.contains(&e.log_id.index))
            .cloned()
            .collect())
    }

    async fn read_vote(&mut self) -> std::io::Result<Option<Vote>> {
        Ok(self.doc().vote)
    }
}

impl RaftLogStorage<LayoutConfig> for LayoutStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> std::io::Result<LogState<LayoutConfig>> {
        let doc = self.doc();
        Ok(LogState {
            last_purged_log_id: doc.purged,
            last_log_id: doc.log.last().map(|e| e.log_id).or(doc.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> std::io::Result<()> {
        let vote = *vote;
        self.update(move |doc| {
            doc.vote = Some(vote);
            true
        })
        .await
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<LayoutConfig>,
    ) -> std::io::Result<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<_> = entries.into_iter().collect();
        self.update(move |doc| {
            doc.log.extend(entries);
            true
        })
        .await?;
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogId>) -> std::io::Result<()> {
        self.update(move |doc| {
            doc.log
                .retain(|e| last.is_some_and(|last| e.log_id.index <= last.index));
            true
        })
        .await
    }

    async fn purge(&mut self, log_id: LogId) -> std::io::Result<()> {
        self.update(move |doc| {
            doc.log.retain(|e| e.log_id.index > log_id.index);
            doc.purged = Some(log_id);
            true
        })
        .await
    }
}

impl RaftSnapshotBuilder<LayoutConfig> for LayoutStore {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(&mut self) -> std::io::Result<Snapshot> {
        snapshot_of(&self.doc())
    }
}

impl RaftStateMachine<LayoutConfig> for LayoutStore {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> std::io::Result<(Option<LogId>, StoredMembership)> {
        let doc = self.doc();
        Ok((doc.applied, doc.membership.clone()))
    }

    async fn apply<S>(&mut self, mut stream: S) -> std::io::Result<()>
    where
        S: futures_util::Stream<Item = std::io::Result<EntryResponder<LayoutConfig>>>
            + Unpin
            + OptionalSend,
    {
        use futures_util::StreamExt as _;
        // Every member computes the same layout. A first one that is impossible
        // stops the group on this member before anything is applied.
        let mut layout = self.layout();
        let mut entries = Vec::new();
        let mut answers = Vec::new();
        while let Some(item) = stream.next().await {
            let (entry, responder) = item?;
            let refusal = match &entry.payload {
                EntryPayload::Normal(change) => {
                    let next = match (&layout, change) {
                        (None, LayoutEntry::Genesis(genesis)) => {
                            Ok(genesis.layout().ok_or_else(|| {
                                std::io::Error::other(format!(
                                    "layout log entry {} describes no cluster layout",
                                    entry.log_id
                                ))
                            })?)
                        }
                        (None, _) => Err("the cluster has no layout yet".into()),
                        // Also a second genesis: a new leader may commit it again
                        // when it cannot know that the last one did.
                        (Some(layout), change) => layout.after(change),
                    };
                    match next {
                        Ok(next) => {
                            layout = Some(next);
                            None
                        }
                        Err(refusal) => Some(refusal),
                    }
                }
                EntryPayload::Blank | EntryPayload::Membership(_) => None,
            };
            entries.push(entry);
            answers.extend(responder.map(|responder| (responder, refusal)));
        }
        self.update(move |doc| {
            for entry in entries {
                doc.applied = Some(entry.log_id);
                if let EntryPayload::Membership(m) = entry.payload {
                    doc.membership = StoredMembership::new(Some(entry.log_id), m);
                }
            }
            doc.layout = layout;
            true
        })
        .await?;
        // Answered only now, when it is on disk.
        for (responder, refusal) in answers {
            responder.send(refusal);
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: Cursor<Vec<u8>>,
    ) -> std::io::Result<()> {
        let layout: Option<ClusterLayout> =
            serde_json::from_slice(snapshot.get_ref()).map_err(std::io::Error::other)?;
        let meta = meta.clone();
        self.update(move |doc| {
            doc.applied = meta.last_log_id;
            doc.membership = meta.last_membership;
            doc.layout = layout;
            true
        })
        .await
    }

    async fn get_current_snapshot(&mut self) -> std::io::Result<Option<Snapshot>> {
        let doc = self.doc();
        if doc.applied.is_none() {
            return Ok(None);
        }
        snapshot_of(&doc).map(Some)
    }
}

/// The receive half of the chunked `InstallSnapshot` messages.
impl openraft_legacy::network_v1::SnapshotReceiverFactory<LayoutConfig> for LayoutStore {
    type SnapshotReceiver = Cursor<Vec<u8>>;

    async fn begin_receiving_snapshot(&mut self) -> std::io::Result<Cursor<Vec<u8>>> {
        Ok(Cursor::default())
    }
}

#[cfg(test)]
mod tests {
    use openraft::testing::log::{StoreBuilder, Suite};

    use super::*;

    struct Builder;

    impl StoreBuilder<LayoutConfig, LayoutStore, LayoutStore, tempfile::TempDir> for Builder {
        async fn build(
            &self,
        ) -> Result<
            (tempfile::TempDir, LayoutStore, LayoutStore),
            openraft::StorageError<LayoutConfig>,
        > {
            let dir = tempfile::tempdir().unwrap();
            LayoutStore::create(dir.path(), "dir-1").unwrap();
            let store = LayoutStore::open(dir.path()).unwrap().unwrap();
            Ok((dir, store.clone(), store))
        }
    }

    /// #4848: the debug park is opt-in, and each milestone parks one write.
    #[test]
    fn the_debug_park_is_opt_in_and_stops_at_each_milestone_once() {
        let entry = |index, payload| Entry {
            log_id: LogId::new(super::super::tests::leader(1, 0), index),
            payload,
        };
        let record = super::super::tests::record(3);
        let mut doc = Doc::new("dir-1");
        for (reached, name) in LAYOUT_MILESTONES.into_iter().enumerate() {
            let before = doc.clone();
            match name {
                "record" => doc.record = Some(record.clone()),
                "membership" => doc.log.push(entry(0, EntryPayload::Blank)),
                "vote" => doc.vote = Some(Vote::new(1, 0)),
                "genesis" => {
                    let genesis = LayoutEntry::Genesis(record.clone());
                    doc.log.push(entry(1, EntryPayload::Normal(genesis)));
                }
                _ => doc.layout = record.layout(),
            }
            let expected = std::array::from_fn(|i| i <= reached);
            assert_eq!(doc.milestones(), expected, "{name}");
            for off in [None, Some(""), Some("0"), Some("yes")] {
                assert_eq!(debug_park_milestone(off, &before, &doc), None, "{off:?}");
            }
            for on in ["1", " true "] {
                assert_eq!(debug_park_milestone(Some(on), &before, &doc), Some(name));
                assert_eq!(debug_park_milestone(Some(on), &doc, &doc), None, "{name}");
            }
        }
        // A later vote is no milestone.
        let before = doc.clone();
        doc.vote = Some(Vote::new(2, 1));
        assert_eq!(debug_park_milestone(Some("1"), &before, &doc), None);
    }

    /// openraft's own conformance suite for a log store and state machine.
    #[tokio::test]
    async fn the_store_passes_the_openraft_suite() {
        Suite::test_all(Builder).await.unwrap();
    }

    /// A file from a release on openraft 0.9 opens with its vote, log and layout,
    /// and is written back in the same form, so a node can also go back.
    #[tokio::test]
    async fn the_file_of_a_release_on_openraft_0_9_is_read_and_kept() {
        let record = super::super::tests::record(3);
        let leader = |term, node| serde_json::json!({ "term": term, "node_id": node });
        let id = |term, node, index: u64| serde_json::json!({ "leader_id": leader(term, node), "index": index });
        let membership = serde_json::json!({ "configs": [[0, 1, 2]], "nodes": { "0": { "addr": "" }, "1": { "addr": "" }, "2": { "addr": "" } } });
        let file = serde_json::json!({
            "format": 1,
            "directoryId": "dir-1",
            "record": record,
            "vote": { "leader_id": leader(2, 1), "committed": true },
            "log": [
                { "log_id": id(0, 0, 0), "payload": { "Membership": membership } },
                { "log_id": id(2, 1, 1), "payload": "Blank" },
                { "log_id": id(2, 1, 2), "payload": { "Normal": { "genesis": record } } },
            ],
            "purged": null,
            "applied": id(2, 1, 2),
            "membership": { "log_id": id(0, 0, 0), "membership": membership },
            "layout": record.layout(),
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(LAYOUT_FILE);
        std::fs::write(&path, file.to_string()).unwrap();
        let mut store = LayoutStore::open(dir.path()).unwrap().unwrap();
        assert!(store.has_genesis());
        assert_eq!(store.layout(), record.layout());
        let vote = store.read_vote().await.unwrap().unwrap();
        assert_eq!(vote, Vote::new_committed(2, 1));
        store.save_vote(&vote).await.unwrap();
        let written: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(written, file);
    }

    #[tokio::test]
    async fn a_reopened_store_has_everything_and_keeps_the_first_record() {
        let dir = tempfile::tempdir().unwrap();
        assert!(LayoutStore::open(dir.path()).unwrap().is_none());
        LayoutStore::create(dir.path(), "dir-1").unwrap();
        let mut store = LayoutStore::open(dir.path()).unwrap().unwrap();
        let first = super::super::tests::record(3);
        store.agree(first.clone()).await.unwrap();
        store.agree(super::super::tests::record(5)).await.unwrap();
        store.save_vote(&Vote::new(4, 1)).await.unwrap();
        // Creating it again must not empty it.
        LayoutStore::create(dir.path(), "dir-1").unwrap();
        let mut again = LayoutStore::open(dir.path()).unwrap().unwrap();
        assert_eq!(again.record(), Some(first));
        assert_eq!(again.read_vote().await.unwrap(), Some(Vote::new(4, 1)));
        again.check_owner(Some("dir-1")).unwrap();
        again.check_owner(None).unwrap_err();
        LayoutStore::create(dir.path(), "dir-0").unwrap_err();
    }

    #[test]
    fn an_unreadable_layout_is_an_error_and_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(LAYOUT_FILE);
        for bad in ["", "{", r#"{"format":1}"#, r#"{"format":2}"#] {
            std::fs::write(&path, bad).unwrap();
            assert!(LayoutStore::open(dir.path()).is_err(), "{bad}");
            assert!(LayoutStore::create(dir.path(), "dir-1").is_err(), "{bad}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), bad);
        }
    }

    /// After a failed write the disk is unknown, so no later write may succeed.
    #[tokio::test]
    async fn a_failed_write_stops_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        LayoutStore::create(&data, "dir-1").unwrap();
        let mut store = LayoutStore::open(&data).unwrap().unwrap();
        std::fs::remove_dir_all(&data).unwrap();
        store.save_vote(&Vote::new(1, 0)).await.unwrap_err();
        std::fs::create_dir(&data).unwrap();
        store.save_vote(&Vote::new(2, 0)).await.unwrap_err();
        assert_eq!(store.read_vote().await.unwrap(), None);
    }

    /// On a filesystem that may lose a rename, no vote is acknowledged.
    #[tokio::test]
    async fn an_unproven_filesystem_refuses_the_vote() {
        let dir = tempfile::tempdir().unwrap();
        LayoutStore::create(dir.path(), "dir-1").unwrap();
        let mut store = LayoutStore::open(dir.path()).unwrap().unwrap();
        let _unproven = nano_server_storage::durable_fs::sync_fault::unproven(dir.path());
        store.save_vote(&Vote::new(1, 0)).await.unwrap_err();
        assert_eq!(store.read_vote().await.unwrap(), None);
    }

    /// The write path stopped at each point of one replacement. A stop before the
    /// rename leaves the old state, one after it the new state. The change is
    /// never acknowledged, and the reopened store works on from what it found.
    #[tokio::test]
    async fn a_change_stopped_before_its_directory_sync_is_whole_or_absent() {
        use nano_server_storage::durable_fs::sync_fault;
        use nano_server_storage::marker_files::faults;

        for renamed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(LAYOUT_FILE);
            let staged = dir.path().join(format!("{LAYOUT_FILE}.tmp"));
            LayoutStore::create(dir.path(), "dir-1").unwrap();
            let mut store = LayoutStore::open(dir.path()).unwrap().unwrap();
            store.save_vote(&Vote::new(1, 0)).await.unwrap();
            let before = std::fs::read(&path).unwrap();

            let record = super::super::tests::record(3);
            let unsynced = renamed.then(|| sync_fault::arm(dir.path()));
            if !renamed {
                faults::arm(&path, faults::Op::Rename);
            }
            store.agree(record.clone()).await.unwrap_err();
            faults::clear(&path);
            drop(unsynced);
            assert_eq!(store.record(), None, "acknowledged, renamed: {renamed}");
            assert_eq!(staged.exists(), !renamed);
            assert_eq!(std::fs::read(&path).unwrap() == before, !renamed);
            if !renamed {
                // The process can also stop while it writes the temporary file.
                std::fs::write(&staged, "{").unwrap();
            }

            LayoutStore::create(dir.path(), "dir-1").unwrap();
            let mut again = LayoutStore::open(dir.path()).unwrap().unwrap();
            assert_eq!(again.record(), renamed.then_some(record));
            assert_eq!(again.read_vote().await.unwrap(), Some(Vote::new(1, 0)));
            again.save_vote(&Vote::new(2, 1)).await.unwrap();
            let mut last = LayoutStore::open(dir.path()).unwrap().unwrap();
            assert_eq!(last.read_vote().await.unwrap(), Some(Vote::new(2, 1)));
            assert_eq!(last.record(), again.record());
            assert!(!staged.exists());
        }
    }

    /// A power loss at any moment of a change leaves the state before it or the
    /// state after it, and after the acknowledgement only the state after it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_power_loss_leaves_the_state_before_or_after_a_change() {
        use nano_server_storage::powerloss::{Image, Recorder};

        type State = Option<(Option<Genesis>, Option<Vote>)>;
        async fn state(image: &Image) -> State {
            let dir = tempfile::tempdir().unwrap();
            image.restore(dir.path());
            let mut store = LayoutStore::open(dir.path()).unwrap()?;
            Some((store.record(), store.read_vote().await.unwrap()))
        }

        let dir = tempfile::tempdir().unwrap();
        let recorder = Recorder::start(dir.path());
        let record = super::super::tests::record(3);
        let states: [State; 4] = [
            None,
            Some((None, None)),
            Some((Some(record.clone()), None)),
            Some((Some(record.clone()), Some(Vote::new(1, 0)))),
        ];
        for (change, around) in states.windows(2).enumerate() {
            if change == 0 {
                LayoutStore::create(dir.path(), "dir-1").unwrap();
            } else {
                let mut store = LayoutStore::open(dir.path()).unwrap().unwrap();
                if change == 1 {
                    store.agree(record.clone()).await.unwrap();
                } else {
                    store.save_vote(&Vote::new(1, 0)).await.unwrap();
                }
            }
            let mut seen = [false; 2];
            for image in recorder.take_images() {
                let found = state(&image).await;
                let at = around.iter().position(|s| *s == found);
                seen[at.unwrap_or_else(|| panic!("change {change}: {found:?}"))] = true;
            }
            assert_eq!(seen, [true; 2], "change {change}");
            // It is acknowledged now.
            for image in recorder.take_images() {
                assert_eq!(state(&image).await, around[1], "change {change}");
            }
        }
    }
}
