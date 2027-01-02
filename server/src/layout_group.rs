//! The gateway side of the cluster layout (#4714, #4715, ADR 0076 section 2):
//! where this node's placement comes from at start, what the settings still
//! decide then, and which data directories take part in the layout group. The
//! group itself is in `nano_server_raft::layout_group`.
//!
//! [`resolve`] is the only place that turns settings into a placement, and only
//! while the data directory holds no layout. Every clustered node with a data
//! directory takes part in the group, also one whose directory is older than
//! layouts: its cluster adopts the placement it has. A single node, and a node
//! without a data directory, have no layout.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, Weak};

use axum::http::StatusCode;
use nano_server_raft::layout_group::{
    ChangeRequest, ClusterLayout, Documents, LAYOUT_FILE, LayoutGroup, LayoutSettings, LayoutStore,
    NO_LAYOUT_STATUS, OriginWatch, Resources,
};
use nano_server_runtime::cluster::{
    ClusterSettings, Topology, observers_header, parse_node_id, parse_nodes, parse_observers,
};
use nano_server_storage::{seglog, single_to_multi};
use serde_json::{Value, json};

use crate::documents::DirectoryMarks;
use crate::{ReplicationMode, ServerImpl, grow, node_identity, promoted_lineage};

/// Set once the node starts its part of the group. Empty on a single node.
pub(crate) type Slot = Part<LayoutGroup>;

/// Set instead of [`Slot`] on a clustered node that starts without a layout file.
pub(crate) type WatchSlot = Part<OriginWatch>;

/// A part of the server that runs in a task, once it is started. The task ends
/// with the last owning clone. One that needs the server itself gets it with a
/// [`Part::borrowed`] clone: an owning one would keep the server alive for ever
/// (#5177).
pub(crate) struct Part<T>(Held<T>);

enum Held<T> {
    Owned(Arc<OnceLock<Running<T>>>),
    Borrowed(Weak<OnceLock<Running<T>>>),
}

struct Running<T> {
    part: Arc<T>,
    task: tokio::task::AbortHandle,
}

impl<T> Drop for Running<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl<T> Default for Part<T> {
    fn default() -> Self {
        Self(Held::Owned(Arc::default()))
    }
}

impl<T> Clone for Part<T> {
    fn clone(&self) -> Self {
        Self(match &self.0 {
            Held::Owned(slot) => Held::Owned(slot.clone()),
            Held::Borrowed(slot) => Held::Borrowed(slot.clone()),
        })
    }
}

impl<T> Part<T> {
    /// The same part, for what the part itself holds.
    fn borrowed(&self) -> Self {
        Self(Held::Borrowed(match &self.0 {
            Held::Owned(slot) => Arc::downgrade(slot),
            Held::Borrowed(slot) => slot.clone(),
        }))
    }

    /// `None` until it is started, and for a borrower once the server is gone.
    pub(crate) fn get(&self) -> Option<Arc<T>> {
        let part = |slot: &OnceLock<Running<T>>| slot.get().map(|r| r.part.clone());
        match &self.0 {
            Held::Owned(slot) => part(slot),
            Held::Borrowed(slot) => part(&*slot.upgrade()?),
        }
    }

    /// Starts `part` with the task that `run` makes, unless one is started.
    fn start<F>(&self, part: T, run: impl FnOnce(Arc<T>) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Held::Owned(slot) = &self.0 else {
            return;
        };
        slot.get_or_init(|| {
            let part = Arc::new(part);
            let task = tokio::spawn(run(part.clone())).abort_handle();
            Running { part, task }
        });
    }
}

/// The store and settings of a node that takes part.
pub(crate) struct Start {
    store: LayoutStore,
    settings: LayoutSettings,
}

/// The cluster as this node starts with it.
#[derive(Clone, Debug)]
pub(crate) struct Resolved {
    pub(crate) topology: Topology,
    /// How the settings differ from the layout. The layout wins.
    pub(crate) differences: Vec<String>,
    /// Whether the cluster starts from node 0 alone and grows (#4337).
    pub(crate) growing: bool,
    /// Whether the placement is from the settings, not from a stored layout.
    pub(crate) from_settings: bool,
}

/// Asks a single node and two empty ones to become a cluster of three (#4337).
pub(crate) const GROW_ENV: &str = "NANOBPMN_GROW";

impl Resolved {
    /// Refuses a growing or grown cluster without Raft: its partitions are hosted
    /// by Raft only. They would never get a leader to grow with, and the first node
    /// would take writes that the other voters never see.
    pub(crate) fn check_raft(&self, raft: bool) -> Result<(), String> {
        if !self.growing || raft {
            return Ok(());
        }
        Err(format!(
            "{GROW_ENV} needs NANOBPMN_RAFT=1, also after the cluster has grown"
        ))
    }
}

/// How many nodes a grow ends with, all of them voters of every partition.
const GROWN_NODES: u32 = 3;

/// The directory of `root`: an empty path means the current one.
fn directory(root: &Path) -> &Path {
    if root.as_os_str().is_empty() {
        Path::new(".")
    } else {
        root
    }
}

fn mode_name(mode: ReplicationMode) -> &'static str {
    match mode {
        ReplicationMode::Quorum => "quorum",
        ReplicationMode::LeaderDurable => "leader-durable",
    }
}

/// The address of each member. `NANOBPMN_NODES` may name a new address of a
/// member (at its id), but it may also be short, or in another order: it only
/// finds the cluster. So an entry replaces the address in the layout only when
/// the list no longer has that address, and the entry is not the address of
/// another member.
fn addresses(layout: &ClusterLayout, nodes: &[String]) -> Vec<String> {
    let known = layout.addresses();
    let complete = nodes.len() >= known.len();
    let moved = |id: usize, old: &String| {
        nodes
            .get(id)
            .filter(|new| complete && !nodes.contains(old) && !known.contains(new))
            .cloned()
    };
    known
        .iter()
        .enumerate()
        .map(|(id, old)| moved(id, old).unwrap_or_else(|| old.clone()))
        .collect()
}

/// The cluster from a stored layout. The settings only name this node and find
/// the others (ADR 0076 section 2). An `Err` is a setting that must match.
fn from_layout(
    layout: &ClusterLayout,
    var: &dyn Fn(&str) -> Option<String>,
    partitions: u64,
    mode: ReplicationMode,
) -> Result<Resolved, String> {
    let stored = u64::try_from(layout.partitions.len()).unwrap_or(u64::MAX);
    let must_match = [
        (
            "NANOBPMN_PARTITIONS",
            partitions.to_string(),
            stored.to_string(),
        ),
        (
            "NANOBPMN_REPLICATION",
            mode_name(mode).to_string(),
            layout.replication_mode.clone(),
        ),
    ];
    for (setting, own, stored) in must_match {
        if own != stored {
            return Err(format!(
                "{setting} is {own}, but the stored cluster layout has {stored}. It cannot change \
                 after the first start: set {setting}={stored}"
            ));
        }
    }
    let nodes = var("NANOBPMN_NODES").as_deref().map(parse_nodes);
    let nodes = nodes.unwrap_or_default();
    let known = layout.addresses();
    let size = u32::try_from(known.len()).unwrap_or(u32::MAX);
    let node_id = var("NANOBPMN_NODE_ID");
    let node_id = parse_node_id(node_id.as_deref(), size, "the stored cluster layout")?;
    let topology = layout.topology(node_id, addresses(layout, &nodes));

    let mut differences = Vec::new();
    // The addresses may have credentials, so they are not repeated.
    if nodes != known {
        differences.push(
            "NANOBPMN_NODES is not the list of members in the cluster layout; it is used only to \
             find them"
                .to_string(),
        );
    }
    let observers = var("NANOBPMN_OBSERVERS").unwrap_or_default();
    if parse_observers(&observers, size).as_ref() != Ok(&topology.observers) {
        differences.push(format!(
            "NANOBPMN_OBSERVERS is ignored: it is {:?}, and the observers in the cluster layout \
             are {:?}",
            observers.trim(),
            observers_header(&topology.observers)
        ));
    }
    let rf = var("NANOBPMN_RF").and_then(|v| v.trim().parse::<u32>().ok());
    let rf = rf.unwrap_or(1).clamp(1, topology.num_voters());
    if rf != layout.replication_factor {
        differences.push(format!(
            "NANOBPMN_RF is ignored: it is {rf}, and the cluster layout was made with {}",
            layout.replication_factor
        ));
    }
    Ok(Resolved {
        topology,
        differences,
        growing: false,
        from_settings: false,
    })
}

/// The cluster of a node that is to grow, before the layout lists the others:
/// node 0 has every partition, and the others only follow (#4337).
fn growing_cluster(settings: ClusterSettings, mode: ReplicationMode) -> Result<Resolved, String> {
    let refuse = |what: &str| Err(format!("{GROW_ENV} needs {what}"));
    if mode != ReplicationMode::Quorum {
        return refuse("NANOBPMN_REPLICATION=quorum");
    }
    if !settings.observers.is_empty() {
        return refuse("a cluster without NANOBPMN_OBSERVERS");
    }
    if settings.peers.len() != GROWN_NODES as usize || settings.replication_factor != GROWN_NODES {
        return refuse("three nodes in NANOBPMN_NODES, the existing one first, and NANOBPMN_RF=3");
    }
    Ok(Resolved {
        topology: Topology::growing(settings),
        differences: Vec::new(),
        growing: true,
        from_settings: true,
    })
}

/// Whether the settings ask to grow.
fn asks_to_grow(var: &dyn Fn(&str) -> Option<String>) -> bool {
    var(GROW_ENV).is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// Where the partitions are: what the layout stored in `root` says, or the
/// placement of the settings if there is none. It only reads.
fn resolve(
    root: Option<&Path>,
    var: &dyn Fn(&str) -> Option<String>,
    partitions: u64,
    mode: ReplicationMode,
) -> Result<Resolved, String> {
    let store = match root {
        Some(root) => LayoutStore::open(directory(root))?,
        None => None,
    };
    let identity = root.map(node_identity::is_growing).transpose()?.flatten();
    let growing = identity.unwrap_or_else(|| asks_to_grow(var));
    if identity == Some(false) && asks_to_grow(var) {
        return Err(format!(
            "{GROW_ENV} is set, but this data directory is from a cluster that did not start \
             from one node. Unset it"
        ));
    }
    if let Some(layout) = store.and_then(|s| s.placement()) {
        // Version 1 of a growing cluster has only the first node.
        if !growing || layout.members.len() > 1 {
            return from_layout(&layout, var, partitions, mode).map(|resolved| Resolved {
                growing,
                ..resolved
            });
        }
    }
    let settings = ClusterSettings::try_from_config(
        partitions,
        var("NANOBPMN_NODES").as_deref(),
        var("NANOBPMN_NODE_ID").as_deref(),
        var("NANOBPMN_OBSERVERS").as_deref().unwrap_or_default(),
        var("NANOBPMN_RF").as_deref(),
    )
    .map_err(|(_, e)| e)?;
    if growing {
        if root.is_none() {
            return Err(format!(
                "{GROW_ENV} needs a data directory: set NANOBPMN_DATA_DIR"
            ));
        }
        return growing_cluster(settings, mode);
    }
    Ok(Resolved {
        topology: Topology::genesis(settings),
        differences: Vec::new(),
        growing: false,
        from_settings: true,
    })
}

/// [`resolve`] for this process.
pub(crate) fn resolve_from_env() -> Result<Resolved, String> {
    let (journal, _) = crate::data_paths_from_env();
    resolve(
        journal.as_deref().and_then(Path::parent),
        &|name| std::env::var(name).ok(),
        crate::partition_count_from_env() as u64,
        crate::replication_mode_from_env(),
    )
}

/// Refuses a layout file that does not belong to the identity in `root`, and an
/// identity whose layout file is gone. Without its vote in the layout group this
/// member could vote twice, and it would compute a placement again (V4).
fn check_layout_file(root: &Path) -> Result<(), String> {
    if let Some(store) = LayoutStore::open(directory(root))? {
        let identity = node_identity::cluster_and_directory(root)?;
        return store.check_owner(identity.as_ref().map(|(_, directory)| directory.as_str()));
    }
    if node_identity::has_layout_file(root)? {
        return Err(format!(
            "the cluster layout of this data directory ({}) is missing. Restore it from a backup \
             of this node, or empty the whole data directory so that the node copies its data \
             from the others",
            directory(root).join(LAYOUT_FILE).display()
        ));
    }
    Ok(())
}

/// Why this node keeps the cluster from storing its first layout: a partition it
/// leads as a promoted observer (ADR 0072), which version 1 would not describe.
fn promoted_observer(root: &Path) -> Option<String> {
    match promoted_lineage::read_marker(root) {
        Ok(None) => None,
        Ok(Some(_)) => Some(
            "this observer was promoted and leads partitions. Hand the votes back to the voting \
             nodes first"
                .into(),
        ),
        Err(e) => Some(e),
    }
}

/// What a cluster member keeps in the directories of its journal and read model.
fn is_member_data(name: &str) -> bool {
    name == "raft"
        || name.contains("snapshot")
        || ["journal.", "read-model", "var-store.", "var-spill."]
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// The first entry of `dir` whose name `matches`.
fn find_entry(dir: &Path, matches: impl Fn(&str) -> bool) -> Result<Option<PathBuf>, String> {
    let unreadable = |e: std::io::Error| format!("cannot read {}: {e}", dir.display());
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(unreadable(e)),
    };
    for entry in entries {
        let entry = entry.map_err(unreadable)?;
        if matches(&entry.file_name().to_string_lossy()) {
            return Ok(Some(entry.path()));
        }
    }
    Ok(None)
}

/// Refuses to begin a grow with the wrong data: the first node brings all of it,
/// and the others bring none. The read model `db` can be in a directory of its
/// own. Nothing was written to either yet.
fn check_first_grow(root: &Path, db: Option<&Path>, node_id: u32) -> Result<(), String> {
    let dir = directory(root);
    let db_dir = db.map(nano_server_storage::basecopy::parent_dir);
    if node_id == 0 {
        if find_entry(dir, seglog::is_journal)?.is_none() {
            return Err(format!(
                "{GROW_ENV} is set, but {} has no data of a single node (journal.jsonl). The \
                 existing node must be the first in NANOBPMN_NODES, with NANOBPMN_NODE_ID=0 and \
                 its own data directory",
                dir.display()
            ));
        }
        // It would answer reads instead of the node's own read model.
        if let Some(db_dir) = db_dir
            && let Some(old) = find_entry(db_dir, crate::voter_read::is_voter_store)?
        {
            return Err(format!(
                "{GROW_ENV} is set, but {} is from a member of another cluster. Move all \
                 read-model.voter.* files away",
                old.display()
            ));
        }
        return Ok(());
    }
    let mut found = find_entry(dir, is_member_data)?;
    if let (None, Some(db), Some(db_dir)) = (&found, db, db_dir) {
        found = find_entry(db_dir, is_member_data)?;
        if found.is_none() {
            found = single_to_multi::read_model_file(db)
                .map_err(|e| format!("cannot read {}: {e}", db_dir.display()))?;
        }
    }
    match found {
        None => Ok(()),
        Some(old) => Err(format!(
            "{GROW_ENV} is set, but {} already has data ({}). A node that joins starts with an \
             empty data directory",
            old.parent().unwrap_or(dir).display(),
            old.display()
        )),
    }
}

/// The size of all files below `dir`. What vanishes meanwhile counts as empty. So
/// does a directory below it that this process may not read, such as `lost+found`:
/// it holds none of its data.
fn size_of(dir: &Path) -> std::io::Result<u64> {
    use std::io::ErrorKind::{NotFound, PermissionDenied};
    let entries = match std::fs::read_dir(dir) {
        Err(e) if e.kind() == NotFound => return Ok(0),
        entries => entries?,
    };
    let mut size = 0u64;
    for entry in entries {
        let entry = entry?;
        let below = match entry.metadata() {
            Ok(m) if m.is_dir() => match size_of(&entry.path()) {
                Err(e) if e.kind() == PermissionDenied => 0,
                below => below?,
            },
            Err(e) if e.kind() == NotFound => 0,
            file => file?.len(),
        };
        size = size.saturating_add(below);
    }
    Ok(size)
}

fn documents_of(marks: Result<Option<DirectoryMarks>, impl Into<String>>) -> Documents {
    match marks {
        Ok(None) => Documents::InMemory,
        Ok(Some(marks)) => Documents::Directory {
            mark: marks.own,
            found: marks.found,
        },
        Err(e) => Documents::Unknown(e.into()),
    }
}

/// What this node has for the copies of a grow (S1). It looks at every file, so it
/// blocks.
fn resources(dirs: &[PathBuf]) -> Result<Resources, String> {
    let marks = crate::documents::store().directory_marks();
    let documents = documents_of(marks.map_err(|e| format!("{e:?}")));
    // One data directory may be inside another.
    let outer = dirs.iter().map(|d| directory(d)).filter(|d| {
        !dirs
            .iter()
            .any(|o| directory(o) != *d && d.starts_with(directory(o)))
    });
    let mut data_bytes = 0u64;
    for dir in outer {
        let size = size_of(dir).map_err(|e| format!("cannot read {}: {e}", dir.display()))?;
        data_bytes = data_bytes.saturating_add(size);
    }
    Ok(Resources {
        documents,
        free_bytes: dirs
            .iter()
            .filter_map(|d| crate::disk_space_bytes(directory(d)))
            .map(|(free, _)| free)
            .min(),
        data_bytes,
    })
}

/// Checks the identity of the data directories at start, and opens the layout
/// file if this node takes part in the layout group. An `Err` is the reason to
/// refuse the start. `journal` and `db` are the configured paths.
pub(crate) fn check_data_dirs(
    journal: &Path,
    db: Option<&Path>,
    dirs: &[PathBuf],
    resolved: &Resolved,
    mode: ReplicationMode,
) -> Result<Option<Start>, String> {
    let topology = &resolved.topology;
    let root = journal.parent().unwrap_or(Path::new(""));
    check_layout_file(root)?;
    match node_identity::is_growing(root)? {
        Some(true) if topology.is_single_node() => {
            return Err(format!(
                "the data directory {} belongs to a node that grows, or grew, to a cluster. \
                 Start it with the NANOBPMN_NODES list of the cluster",
                directory(root).display()
            ));
        }
        None if resolved.growing => check_first_grow(root, db, topology.node_id)?,
        _ => {}
    }
    // Until the layout lists the others the settings can still change, so at each start.
    if resolved.growing && resolved.from_settings && topology.node_id == 0 {
        single_to_multi::check_source(journal, db, topology.num_partitions)
            .map_err(|e| format!("cannot grow from this node: {e}"))?;
    }
    node_identity::check_or_record(root, dirs, topology, resolved.growing, |directory_id| {
        LayoutStore::create(directory(root), directory_id)
    })?;
    if topology.is_single_node() {
        return Ok(None);
    }
    let Some((cluster_id, directory_id)) = node_identity::cluster_and_directory(root)? else {
        return Ok(None);
    };
    let Some(store) = LayoutStore::open(directory(root))? else {
        return Ok(None);
    };
    let marker_root = root.to_path_buf();
    let data_dirs = dirs.to_vec();
    Ok(Some(Start {
        store,
        settings: LayoutSettings {
            cluster_id,
            directory_id,
            replication_mode: mode_name(mode).into(),
            topology: topology.clone(),
            differences: resolved.differences.clone(),
            blocked: Arc::new(move || promoted_observer(&marker_root)),
            growing: resolved.growing,
            searchable: crate::voter_read::replicas_from_env()?,
            history_sink: crate::history_sink::is_configured()?,
            resources: Arc::new(move || resources(&data_dirs)),
        },
    }))
}

impl ServerImpl {
    /// Starts this node's part of the layout group in the background. Nothing
    /// waits for it, so the partitions serve without its quorum (V5).
    pub(crate) fn start_layout_group(&self, start: Option<Start>) {
        let Some(Start { store, settings }) = start else {
            self.watch_origin();
            return;
        };
        let group = LayoutGroup::new(settings, store, Arc::new(self.peers.clone()));
        let server = ServerImpl {
            layout_group: self.layout_group.borrowed(),
            ..self.clone()
        };
        let group = group.with_partitions(Arc::new(grow::Partitions(server)));
        self.layout_group
            .start(group, |group| async move { group.run().await });
    }

    /// A clustered node without a layout file, such as one that runs in memory,
    /// asks the others whether the cluster grew. Until they answer it has no vote.
    fn watch_origin(&self) {
        let topology = self.engine.topology();
        if topology.is_single_node() {
            return;
        }
        let peers = Arc::new(self.peers.clone());
        let watch = OriginWatch::new(topology.node_id, topology.peers.len(), peers);
        self.origin_watch
            .start(watch, |watch| async move { watch.run().await });
    }

    /// Whether this node may answer the Raft messages that `sender` sends for a
    /// partition (M3): an emptied member of a cluster that grew may not.
    pub(crate) fn admits_partitions(&self, sender: Option<u32>) -> bool {
        match (self.layout_group.get(), self.origin_watch.get()) {
            (Some(group), _) => sender.is_some_and(|s| group.admits_partitions(s)),
            (None, Some(watch)) => sender.is_some_and(|s| watch.admits_partitions(s)),
            // Only a single node: a clustered one sets one of them before it serves.
            (None, None) => true,
        }
    }

    /// Answers another member's layout-group request: a status and a body.
    pub(crate) async fn answer_layout_group(&self, request: Value) -> (u16, Value) {
        let answer = match self.layout_group.get() {
            Some(group) => group.handle(request).await,
            // The slot is set before this node serves, so this answer is final.
            None => {
                let reason = "this node has no cluster layout";
                return (NO_LAYOUT_STATUS, Value::String(reason.into()));
            }
        };
        match answer {
            Ok(body) => (200, body),
            Err(reason) => (503, Value::String(reason)),
        }
    }
}

/// `GET /debug/layout`: the state of the layout group on this node, or `null`
/// when it has none. `POST /debug/layout/cancel` cancels the change in progress
/// and `POST /debug/layout/grow` starts a cancelled grow again (#4337); both
/// answer 409 with the reason when they cannot.
pub(crate) fn router(slot: Slot) -> axum::Router {
    let asked = |slot: Slot, what: ChangeRequest| {
        axum::routing::post(move || async move {
            let result = match slot.get() {
                Some(group) => group.request(what).await,
                None => Err("this node has no cluster layout".into()),
            };
            match result {
                Ok(()) => (StatusCode::ACCEPTED, axum::Json(json!({}))),
                Err(detail) => (
                    StatusCode::CONFLICT,
                    axum::Json(json!({ "detail": detail })),
                ),
            }
        })
    };
    axum::Router::new()
        .route(
            "/debug/layout/cancel",
            asked(slot.clone(), ChangeRequest::Cancel),
        )
        .route(
            "/debug/layout/grow",
            asked(slot.clone(), ChangeRequest::Grow),
        )
        .route(
            "/debug/layout",
            axum::routing::get(move || async move {
                axum::Json(slot.get().map_or(json!(null), |group| group.status()))
            }),
        )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const NODES: &str = "http://a.example.com,http://b.example.com,http://c.example.com";

    type Vars<'a> = &'a [(&'a str, &'a str)];

    fn resolve_with(root: &Path, vars: Vars) -> Result<Resolved, String> {
        let var = |name: &str| {
            let value = vars.iter().find(|(k, _)| *k == name);
            value.map(|(_, v)| v.to_string())
        };
        let partitions = var("NANOBPMN_PARTITIONS").map_or(3, |v| v.parse().unwrap());
        let mode = match var("NANOBPMN_REPLICATION") {
            Some(_) => ReplicationMode::LeaderDurable,
            None => ReplicationMode::Quorum,
        };
        resolve(Some(root), &var, partitions, mode)
    }

    fn start(root: &Path, vars: Vars) -> Result<Option<Start>, String> {
        start_with(&root.join("journal.jsonl"), vars)
    }

    fn start_with(journal: &Path, vars: Vars) -> Result<Option<Start>, String> {
        start_with_db(journal, &journal.with_file_name("read-model.sqlite"), vars)
    }

    fn start_with_db(journal: &Path, db: &Path, vars: Vars) -> Result<Option<Start>, String> {
        let root = journal.parent().unwrap();
        let dirs = [root.to_path_buf(), db.parent().unwrap().to_path_buf()];
        let resolved = resolve_with(root, vars)?;
        check_data_dirs(journal, Some(db), &dirs, &resolved, ReplicationMode::Quorum)
    }

    const FIRST: Vars = &[
        ("NANOBPMN_NODES", NODES),
        ("NANOBPMN_NODE_ID", "1"),
        ("NANOBPMN_RF", "2"),
        ("NANOBPMN_OBSERVERS", "2"),
    ];

    /// `FIRST` with other values.
    fn with<'a>(changes: Vars<'a>) -> Vec<(&'a str, &'a str)> {
        let kept = FIRST
            .iter()
            .filter(|(k, _)| !changes.iter().any(|(c, _)| c == k));
        kept.chain(changes).copied().collect()
    }

    /// The first start of member 1 of three in `root`, for a test of the server.
    pub(crate) fn first_start(root: &Path) -> Start {
        start(root, FIRST).unwrap().unwrap()
    }

    /// The data directory of member 1 after its cluster agreed on a layout.
    async fn with_layout() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let start = start(dir.path(), FIRST).unwrap().unwrap();
        let id = start.settings.directory_id.clone();
        let record = start
            .settings
            .first_layout(&["dir-0".into(), id, "dir-2".into()])
            .unwrap();
        start.store.agree(record).await.unwrap();
        dir
    }

    fn placement(t: &Topology) -> Vec<(u32, Vec<u32>, Vec<u32>)> {
        (0..t.num_partitions)
            .map(|p| (t.owner_of(p), t.replicas_of(p), t.learners_of(p)))
            .collect()
    }

    /// V4: no setting changes a placement that is stored, and each difference is
    /// reported.
    #[tokio::test]
    async fn the_settings_never_change_a_stored_placement() {
        let dir = with_layout().await;
        let first = resolve_with(dir.path(), FIRST).unwrap();
        assert_eq!(first.differences, Vec::<String>::new());
        assert_eq!(first.topology.peers, parse_nodes(NODES));

        for (setting, value) in [
            ("NANOBPMN_RF", "1"),
            ("NANOBPMN_OBSERVERS", ""),
            ("NANOBPMN_OBSERVERS", "0"),
            // Refused on a first start.
            ("NANOBPMN_OBSERVERS", "0,1,2"),
            ("NANOBPMN_NODES", ""),
            ("NANOBPMN_NODES", "http://a.example.com"),
            (
                "NANOBPMN_NODES",
                "http://a.example.com,http://b.example.com,http://c.example.com,http://d.example.com",
            ),
        ] {
            let r = resolve_with(dir.path(), &with(&[(setting, value)])).unwrap();
            assert_eq!(placement(&r.topology), placement(&first.topology));
            assert_eq!(r.topology.observers, [2]);
            assert_eq!(r.topology.node_id, 1);
            assert_eq!(r.topology.peers, first.topology.peers, "{setting}={value}");
            assert_eq!(r.differences.len(), 1, "{:?}", r.differences);
            assert!(r.differences[0].starts_with(setting), "{:?}", r.differences);
        }
    }

    #[tokio::test]
    async fn settings_that_must_match_refuse_the_start() {
        let dir = with_layout().await;
        for (setting, value, reason) in [
            ("NANOBPMN_PARTITIONS", "4", "set NANOBPMN_PARTITIONS=3"),
            (
                "NANOBPMN_REPLICATION",
                "leader-durable",
                "set NANOBPMN_REPLICATION=quorum",
            ),
            ("NANOBPMN_NODE_ID", "3", "from 0 to 2"),
            ("NANOBPMN_NODE_ID", "0", "belongs to cluster member 1"),
        ] {
            let e = start(dir.path(), &with(&[(setting, value)])).err().unwrap();
            assert!(e.contains(reason), "{e}");
        }
        assert!(start(dir.path(), FIRST).unwrap().is_some());
    }

    /// The list is a new address only where it is not something else.
    #[tokio::test]
    async fn the_node_list_gives_a_moved_member_its_new_address() {
        let dir = with_layout().await;
        let n = |x: &str| format!("http://{x}.example.com");
        for (list, expected) in [
            (["a", "b", "d"], ["a", "b", "d"]),
            (["c", "a", "b"], ["a", "b", "c"]),
            (["b", "c", "d"], ["a", "b", "c"]),
        ] {
            let nodes = list.map(n).join(",");
            let r = resolve_with(dir.path(), &with(&[("NANOBPMN_NODES", &nodes)])).unwrap();
            assert_eq!(r.topology.peers, expected.map(n), "{list:?}");
        }
    }

    #[test]
    fn a_new_clustered_directory_takes_part_also_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let first = start(dir.path(), FIRST).unwrap().unwrap();
        let again = start(dir.path(), FIRST).unwrap().unwrap();
        assert_eq!(first.settings.directory_id, again.settings.directory_id);
    }

    /// Adoption: a directory older than layouts takes part, with the placement
    /// its settings gave until now.
    #[test]
    fn an_existing_directory_takes_part() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("journal.p1.jsonl"), "").unwrap();
        let old = resolve_with(dir.path(), FIRST).unwrap().topology;
        let start = start(dir.path(), FIRST).unwrap().unwrap();
        assert_eq!(placement(&start.settings.topology), placement(&old));
        assert!(dir.path().join(LAYOUT_FILE).exists());
    }

    #[test]
    fn a_promoted_observer_blocks_the_first_layout() {
        let dir = tempfile::tempdir().unwrap();
        let start = start(dir.path(), FIRST).unwrap().unwrap();
        assert_eq!((start.settings.blocked)(), None);
        let marker = promoted_lineage::PromotionMarker {
            node: 2,
            generation: 1,
            partitions: vec![promoted_lineage::PromotedPartition {
                partition: 0,
                epoch: 1,
            }],
        };
        std::fs::create_dir(promoted_lineage::raft_dir(dir.path())).unwrap();
        promoted_lineage::commit_marker(dir.path(), &marker).unwrap();
        assert!((start.settings.blocked)().unwrap().contains("promoted"));
        std::fs::write(promoted_lineage::marker_path(dir.path()), "{").unwrap();
        assert!((start.settings.blocked)().is_some());
    }

    /// #4337: the settings of node 0 while it grows, with this number of partitions.
    fn grow(partitions: &str) -> Vec<(&str, &str)> {
        vec![
            ("NANOBPMN_NODES", NODES),
            ("NANOBPMN_NODE_ID", "0"),
            ("NANOBPMN_RF", "3"),
            (GROW_ENV, "1"),
            ("NANOBPMN_PARTITIONS", partitions),
        ]
    }

    /// Raft carries every partition of a cluster that grows or grew, whatever the
    /// setting says by then.
    #[test]
    fn a_growing_cluster_needs_raft() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("journal.jsonl"), "").unwrap();
        for vars in [grow("1"), join()] {
            let first = resolve_with(dir.path(), &vars).unwrap();
            assert!(
                first
                    .check_raft(false)
                    .unwrap_err()
                    .contains("NANOBPMN_RAFT=1")
            );
            assert_eq!(first.check_raft(true), Ok(()));
        }
        start(dir.path(), &grow("1")).unwrap().unwrap();
        let mut unset = grow("1");
        unset.retain(|(k, _)| *k != GROW_ENV);
        let later = resolve_with(dir.path(), &unset).unwrap();
        assert!(later.check_raft(false).is_err());
        // Another cluster may still run without it.
        let other = tempfile::tempdir().unwrap();
        let other = resolve_with(other.path(), FIRST).unwrap();
        assert_eq!(other.check_raft(false), Ok(()));
    }

    /// Without a data directory nothing would be left of the growth after a restart.
    #[test]
    fn a_node_without_a_data_directory_does_not_grow() {
        let var = |name: &str| {
            let vars = grow("1");
            let value = vars.iter().find(|(k, _)| *k == name);
            value.map(|(_, v)| v.to_string())
        };
        let e = resolve(None, &var, 1, ReplicationMode::Quorum).unwrap_err();
        assert!(e.contains("NANOBPMN_DATA_DIR"), "{e}");
    }

    /// A journal of two partitions.
    const TWO: &str = "0\t{\"ProcessInstanceCompleted\":{\"instance_key\":1}}\n\
                       1\t{\"ProcessInstanceCompleted\":{\"instance_key\":1}}\n";

    /// The layout would leave the other partitions out, so nothing is recorded.
    #[test]
    fn a_grow_with_another_partition_count_records_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let journal = dir.path().join("journal.jsonl");
        std::fs::write(&journal, TWO).unwrap();
        let count = || std::fs::read_dir(dir.path()).unwrap().count();
        let e = start(dir.path(), &grow("1")).err().unwrap();
        assert!(e.contains("set NANOBPMN_PARTITIONS=2"), "{e}");
        assert_eq!(count(), 1);
        start(dir.path(), &grow("2")).unwrap().unwrap();
        // Nor may a later start change it while the settings still decide.
        let e = start(dir.path(), &grow("1")).err().unwrap();
        assert!(e.contains("set NANOBPMN_PARTITIONS=2"), "{e}");
    }

    #[test]
    fn a_grow_from_a_journal_with_another_name_records_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let custom = dir.path().join("journal.custom.jsonl");
        std::fs::write(&custom, TWO).unwrap();
        std::fs::write(dir.path().join("read-model.p0.sqlite"), "").unwrap();
        std::fs::write(dir.path().join("read-model.p1.sqlite"), "").unwrap();
        // Alone, with the settings that name it and with those that do not.
        for journal in [&custom, &dir.path().join("journal.jsonl")] {
            let e = start_with(journal, &grow("2")).err().unwrap();
            assert!(e.contains("no data of a single node"), "{e}");
        }
        // Beside the empty journal that an earlier segmented start made.
        std::fs::write(dir.path().join("journal.jsonl"), "").unwrap();
        let e = start_with(&custom, &grow("2")).err().unwrap();
        assert!(e.contains("rename it to"), "{e}");
        assert!(!dir.path().join("node-identity.json").exists());
        std::fs::rename(&custom, dir.path().join("journal.jsonl")).unwrap();
        start_with(&custom, &grow("2")).unwrap().unwrap();
    }

    /// The settings of a node that joins the grow.
    fn join() -> Vec<(&'static str, &'static str)> {
        let mut vars = grow("1");
        vars[1].1 = "1";
        vars
    }

    /// Old data would count as a copy that is already there, also when it is in the
    /// read model's own directory.
    #[test]
    fn a_node_with_old_data_does_not_join_a_grow() {
        for (in_root, name) in [
            (true, "journal.jsonl"),
            (true, "msnapshot.bin"),
            (true, "var-store.sqlite"),
            (true, "raft"),
            (false, "read-model.voter.p0.g3.sqlite"),
            (false, "var-spill.sqlite"),
            (false, "history.db"),
            (false, "history.terminal-archive.db"),
            (false, "history.history.2.sqlite"),
            (false, "history.p2.db"),
            (false, "history.p2.terminal-archive.db"),
        ] {
            let (root, reads) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let (journal, db) = (
                root.path().join("journal.jsonl"),
                reads.path().join("history.db"),
            );
            let old = if in_root { root.path() } else { reads.path() }.join(name);
            std::fs::write(&old, "").unwrap();
            let e = start_with_db(&journal, &db, &join()).err().expect(name);
            assert!(e.contains("already has data"), "{e}");
            assert!(e.contains(name), "{e}");
            assert!(!root.path().join("node-identity.json").exists());
            std::fs::remove_file(old).unwrap();
            // A file of something else does not matter.
            std::fs::write(reads.path().join("history.txt"), "").unwrap();
            start_with_db(&journal, &db, &join()).unwrap().unwrap();
        }
    }

    /// The first node would answer reads from another cluster's voter store.
    #[test]
    fn the_first_node_does_not_grow_beside_an_old_voter_store() {
        let (root, reads) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (journal, db) = (
            root.path().join("journal.jsonl"),
            reads.path().join("read-model.sqlite"),
        );
        std::fs::write(&journal, "").unwrap();
        let old = reads.path().join("read-model.voter.p0.g3.sqlite");
        std::fs::write(&old, "").unwrap();
        let e = start_with_db(&journal, &db, &grow("1")).err().unwrap();
        assert!(e.contains("from a member of another cluster"), "{e}");
        assert!(!root.path().join("node-identity.json").exists());
        std::fs::remove_file(old).unwrap();
        start_with_db(&journal, &db, &grow("1")).unwrap().unwrap();
    }

    /// Nested directories count once, and the free space is known.
    #[test]
    fn the_resources_are_the_size_and_the_free_space_of_the_data() {
        let dir = tempfile::tempdir().unwrap();
        let inner = dir.path().join("inner");
        std::fs::create_dir(&inner).unwrap();
        std::fs::write(dir.path().join("a"), [0; 10]).unwrap();
        std::fs::write(inner.join("b"), [0; 5]).unwrap();
        let r = resources(&[inner, dir.path().to_path_buf()]).unwrap();
        assert_eq!((r.data_bytes, r.documents), (15, Documents::InMemory));
        assert_eq!(r.free_bytes.is_some(), cfg!(unix));
    }

    /// Data that cannot be read must not count as no data.
    #[test]
    fn a_data_directory_that_cannot_be_read_has_no_size() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, "").unwrap();
        let e = resources(&[file]).unwrap_err();
        assert!(e.contains("cannot read"), "{e}");
        let missing = resources(&[dir.path().join("missing")]).unwrap();
        assert_eq!(missing.data_bytes, 0);
    }

    /// Two nodes with the same read error must not look like two with one directory.
    #[test]
    fn an_unreadable_document_directory_has_no_marks() {
        assert_eq!(documents_of(Ok::<_, &str>(None)), Documents::InMemory);
        assert_eq!(
            documents_of(Err("denied")),
            Documents::Unknown("denied".into())
        );
    }

    #[test]
    fn a_single_node_has_no_layout() {
        let dir = tempfile::tempdir().unwrap();
        assert!(start(dir.path(), &[]).unwrap().is_none());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn an_unreadable_layout_refuses_the_start() {
        let dir = tempfile::tempdir().unwrap();
        start(dir.path(), FIRST).unwrap();
        std::fs::write(dir.path().join(LAYOUT_FILE), "{").unwrap();
        let e = start(dir.path(), FIRST).err().unwrap();
        assert!(e.contains("cannot read the cluster layout"), "{e}");
    }

    /// Without the file the node would compute its placement again.
    #[tokio::test]
    async fn a_lost_layout_or_identity_refuses_the_start() {
        let dir = with_layout().await;
        let identity = dir.path().join("node-identity.json");
        let kept = std::fs::read(&identity).unwrap();
        std::fs::remove_file(&identity).unwrap();
        let e = start(dir.path(), FIRST).err().unwrap();
        assert!(e.contains("does not belong to the identity"), "{e}");
        assert!(!identity.exists());

        std::fs::write(&identity, kept).unwrap();
        std::fs::remove_file(dir.path().join(LAYOUT_FILE)).unwrap();
        let e = start(dir.path(), FIRST).err().unwrap();
        assert!(e.contains("is missing"), "{e}");
        assert!(!dir.path().join(LAYOUT_FILE).exists());
    }

    /// The file has the vote of one member, so another member's file is refused
    /// although both are in the same record, and also before there is a record.
    #[tokio::test]
    async fn the_layout_file_of_another_member_refuses_the_start() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let vars = [
            with(&[("NANOBPMN_NODE_ID", "0")]),
            with(&[("NANOBPMN_NODE_ID", "1")]),
        ];
        let file = |id: usize| dirs[id].path().join(LAYOUT_FILE);
        let first = [0, 1].map(|id| start(dirs[id].path(), &vars[id]).unwrap().unwrap());
        let ids = first.each_ref().map(|s| s.settings.directory_id.clone());
        let [a, b] = ids;
        let record = first[0].settings.first_layout(&[a, b, "dir-2".into()]);

        for agreed in [false, true] {
            if agreed {
                for s in &first {
                    s.store.agree(record.clone().unwrap()).await.unwrap();
                }
            }
            let own = std::fs::read(file(0)).unwrap();
            let other = std::fs::read(file(1)).unwrap();
            std::fs::write(file(0), &other).unwrap();
            let e = start(dirs[0].path(), &vars[0]).err();
            let e = e.unwrap_or_else(|| panic!("started, agreed: {agreed}"));
            assert!(e.contains("does not belong to the identity"), "{e}");
            assert_eq!(std::fs::read(file(0)).unwrap(), other);
            std::fs::write(file(0), own).unwrap();
            assert!(start(dirs[0].path(), &vars[0]).unwrap().is_some());
        }
    }

    /// #4337: this release runs on every version, but not on a forced recovery.
    #[tokio::test]
    async fn a_changed_layout_starts_and_a_later_generation_does_not() {
        let dir = with_layout().await;
        let path = dir.path().join(LAYOUT_FILE);
        let mut doc: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let record = LayoutStore::open(dir.path()).unwrap().unwrap().record();
        let layout = record.and_then(|r| r.layout());
        let layout = serde_json::to_value(layout.unwrap()).unwrap();
        for (field, value, reason) in [
            ("version", json!(1), None),
            ("version", json!(2), None),
            ("generation", json!(2), Some("forced recovery")),
        ] {
            doc["layout"] = layout.clone();
            doc["layout"][field] = value;
            std::fs::write(&path, doc.to_string()).unwrap();
            let result = start(dir.path(), FIRST).err();
            match reason {
                None => assert_eq!(result, None),
                Some(reason) => assert!(result.unwrap().contains(reason)),
            }
        }
    }
}
