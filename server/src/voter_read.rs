//! Every voter keeps its own read model (#4603, ADR 0075 §7).
//!
//! With `NANOBPMN_READ_MODEL_REPLICAS=voters`, a node projects each partition
//! it replicates but does not own from the Raft entries it applies, into a
//! store of its own beside its owned shards. The default, `owner`, keeps the
//! read model on a partition's owner only.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

use nano_server_storage::readstore::ExportSignals;
use nano_server_storage::voter_projector::{MissingEntries, VoterProjector};
use nano_server_storage::voter_tap::{DEFAULT_QUEUE_EVENTS, VoterTap};

use crate::*;

/// Which nodes keep a partition's read model: `owner` (default) or `voters`.
pub(crate) const REPLICAS_ENV: &str = "NANOBPMN_READ_MODEL_REPLICAS";

/// Events one projection transaction takes at most.
const STEP_EVENTS: usize = 4096;
/// How long the projector waits for an entry before it looks around.
const STEP_WAIT: Duration = Duration::from_millis(250);
/// Pause after a failed projection, which is then tried again.
const RETRY_WAIT: Duration = Duration::from_secs(1);

/// Pause between two attempts to get a copy from a peer.
const REFILL_WAIT: Duration = Duration::from_secs(2);
/// How often a partition's store is proven current for the metrics. Reads
/// prove it themselves, each time.
const VERIFY_EVERY: Duration = Duration::from_secs(1);
/// Bound on one such proof.
const VERIFY_WAIT: Duration = Duration::from_secs(4);
/// How long the metrics report such a proof.
const VERIFIED_FOR: Duration = Duration::from_secs(5);
/// How often a waiter looks at an owned shard's cursor.
const OWNED_POLL: Duration = Duration::from_millis(5);

#[cfg(test)]
tokio::task_local! {
    /// Runs in [`ServerImpl::voter_read_is_current`] after the wait, with the
    /// partition being proven. The proofs of one read run concurrently, so a
    /// hook that changes another partition races that partition's fence.
    pub(crate) static VOTER_READ_BEFORE_RECHECK: Arc<dyn Fn(&ServerImpl, u64) + Send + Sync>;
}

#[cfg(test)]
type WorkerStarted = Box<dyn Fn(&VoterReads, u64)>;

#[cfg(test)]
thread_local! {
    /// Runs in [`VoterReads::start_projection`] as soon as the projector
    /// thread exists: what that thread may already have done by then.
    static VOTER_WORKER_STARTED: std::cell::RefCell<Option<WorkerStarted>> =
        const { std::cell::RefCell::new(None) };
}

/// Parses [`REPLICAS_ENV`]: whether every voter projects.
pub(crate) fn parse_replicas(value: Option<&str>) -> Result<bool, String> {
    match value.map(str::trim) {
        None | Some("" | "owner") => Ok(false),
        Some("voters") => Ok(true),
        Some(other) => Err(format!(
            "{REPLICAS_ENV}={other} is not valid: use `owner` or `voters`"
        )),
    }
}

/// [`parse_replicas`] of this process's environment.
pub(crate) fn replicas_from_env() -> Result<bool, String> {
    parse_replicas(std::env::var(REPLICAS_ENV).ok().as_deref())
}

/// What voter read models need from the rest of the configuration.
#[derive(Clone, Copy, Debug)]
struct Requirements {
    quorum: bool,
    every_node_holds_every_partition: bool,
    retention_off: bool,
    local_exporter: bool,
    on_disk: bool,
    split_off: bool,
}

impl Requirements {
    fn check(self) -> Result<(), String> {
        let unmet = if !self.quorum {
            "quorum replication (NANOBPMN_RAFT=1 without NANOBPMN_REPLICATION=leader-durable)"
        } else if !self.every_node_holds_every_partition {
            "every partition on every node (NANOBPMN_RF equal to the number of nodes)"
        } else if !self.retention_off {
            "history retention to be off: each voter would delete different history"
        } else if !self.local_exporter {
            "the local read model (NANOBPMN_READ_EXPORTER=sqlite)"
        } else if !self.on_disk {
            "a data directory (NANOBPMN_DATA_DIR): a store in memory cannot be copied between nodes"
        } else if !self.split_off {
            // Each node moves instances at its own pace, and a store copied
            // between voters does not bring its history files along.
            "separate history files to be off (NANOBPMN_HISTORY_SPLIT)"
        } else {
            return Ok(());
        };
        Err(format!("{REPLICAS_ENV}=voters needs {unmet}"))
    }
}

/// How far one partition's store is.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Progress {
    pub(crate) cursor: Option<u64>,
    pub(crate) missing: Option<MissingEntries>,
}

impl Progress {
    /// Whether the store holds everything up to `applied`.
    fn covers(&self, applied: Option<u64>) -> bool {
        self.missing.is_none() && self.cursor >= applied
    }
}

/// One partition's read model on this node.
struct VoterShard {
    partition: u64,
    tap: Arc<VoterTap>,
    /// The owned shard this node's exporter fills, used until it misses
    /// entries; `None` for a partition this node does not own.
    owned: Option<Arc<ReadStore>>,
    /// The pause signals of the exporter that fills `owned`.
    exporter: Option<Arc<ExportSignals>>,
    progress: Mutex<Progress>,
    moved: Condvar,
    /// The newest hard pause (its revision) this projection stopped at.
    paused_ack: AtomicU64,
    /// When the store was last proven current, for the metrics only.
    verified: Mutex<Option<Instant>>,
}

impl VoterShard {
    fn new(partition: u64, tap: VoterTap) -> Arc<Self> {
        Arc::new(Self::over(partition, tap, None, None))
    }

    fn over(
        partition: u64,
        tap: VoterTap,
        owned: Option<Arc<ReadStore>>,
        exporter: Option<Arc<ExportSignals>>,
    ) -> Self {
        Self {
            partition,
            tap: Arc::new(tap),
            owned,
            exporter,
            progress: Mutex::default(),
            moved: Condvar::new(),
            paused_ack: AtomicU64::new(0),
            verified: Mutex::default(),
        }
    }

    /// The owned shard, while it still answers for the partition.
    fn intact_owned(&self) -> Option<&Arc<ReadStore>> {
        self.owned.as_ref().filter(|_| self.tap.is_watching())
    }

    fn lock(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn publish(&self, projector: &mut VoterProjector) {
        if let Err(e) = projector.record_pause(&self.tap) {
            tracing::warn!(
                partition = self.partition,
                "recording the exporting pause in the voter read model failed, retrying: {e}"
            );
        }
        *self.lock() = Progress {
            cursor: projector.cursor(),
            missing: projector.missing(),
        };
        if projector.missing().is_none()
            && let Some(revision) = self.tap.pause_reached(projector.cursor())
        {
            self.ack_paused(revision);
        }
        if let Err(e) = projector.report(&self.tap) {
            tracing::warn!(
                partition = self.partition,
                "syncing the voter read model failed, so log cleanup keeps waiting for it: {e}"
            );
        }
        self.moved.notify_all();
    }

    fn current_progress(&self) -> Progress {
        match self.intact_owned() {
            Some(store) => Progress {
                cursor: store.raft_cursor().ok().flatten(),
                missing: None,
            },
            None => *self.lock(),
        }
    }

    /// Whether a store at `progress` answers reads of everything up to
    /// `applied`. While exporting is hard-paused, a store that holds
    /// everything before the pause does: reads answer as of the pause, as
    /// they do on a partition's owner without voter read models.
    fn covers(&self, progress: &Progress, applied: Option<u64>) -> bool {
        progress.covers(applied)
            || (progress.missing.is_none()
                && (self.tap.pause_reached(progress.cursor).is_some() || self.exporter_paused()))
    }

    /// Whether the node's exporter, while it fills this shard, stopped at the
    /// hard pause in effect. After a restart only it knows where that was.
    fn exporter_paused(&self) -> bool {
        let (Some(_), Some(exporter)) = (self.intact_owned(), &self.exporter) else {
            return false;
        };
        self.tap
            .pause()
            .is_some_and(|revision| revision > 0 && exporter.paused_ack() >= revision)
    }

    fn ack_paused(&self, revision: u64) {
        self.paused_ack.fetch_max(revision, Ordering::AcqRel);
    }

    /// The newest hard pause this shard's projection stopped at; `None` while
    /// the node's exporter fills it, which acknowledges a pause itself.
    fn pause_acknowledged(&self) -> Option<u64> {
        (!self.tap.is_watching()).then(|| self.paused_ack.load(Ordering::Acquire))
    }

    fn is_verified(&self) -> bool {
        let at = *self.verified.lock().unwrap_or_else(|e| e.into_inner());
        self.current_progress().missing.is_none()
            && at.is_some_and(|at| at.elapsed() < VERIFIED_FOR)
    }

    /// Waits until the store covers `applied`; `false` on timeout or when
    /// entries are missing. Blocks the calling thread.
    fn wait_covers(&self, applied: Option<u64>, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while self.intact_owned().is_some() {
            if self.covers(&self.current_progress(), applied) {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(OWNED_POLL);
        }
        let timeout = deadline.saturating_duration_since(Instant::now());
        let (progress, _) = self
            .moved
            .wait_timeout_while(self.lock(), timeout, |p| {
                p.missing.is_none() && !self.covers(p, applied)
            })
            .unwrap_or_else(|e| e.into_inner());
        self.covers(&progress, applied)
    }

    /// The projector thread: runs until the tap closes.
    fn run(&self, voter: &Weak<VoterReads>, mut projector: VoterProjector) {
        let partition = self.partition;
        let mut reported = None;
        while !self.tap.is_closed() {
            match projector.step(&self.tap, STEP_EVENTS, STEP_WAIT) {
                Ok(_) => self.publish(&mut projector),
                Err(e) => {
                    tracing::warn!(partition, "voter projection failed, retrying: {e}");
                    std::thread::sleep(RETRY_WAIT);
                }
            }
            let Some(m) = projector.missing() else {
                reported = None;
                continue;
            };
            let first = reported != Some(m);
            reported = Some(m);
            if first {
                tracing::warn!(
                    partition,
                    cursor = m.cursor,
                    needed = m.needed,
                    "this voter's read model misses committed entries; it answers no reads \
                     until it is filled from a complete voter (#4603)"
                );
            }
            // A hard pause covers a copy like any other write to the store.
            if let Some(revision) = self.tap.pause() {
                self.ack_paused(revision);
                std::thread::sleep(STEP_WAIT);
                continue;
            }
            let refilled = voter
                .upgrade()
                .ok_or_else(|| "shutting down".to_string())
                .and_then(|v| v.refill(partition, m, &mut projector));
            match refilled {
                Ok(node) => {
                    tracing::info!(
                        partition,
                        cursor = projector.cursor(),
                        "voter read model filled from node {node}"
                    );
                    self.publish(&mut projector);
                }
                Err(e) => {
                    if first {
                        tracing::warn!(partition, "no copy yet, trying again: {e}");
                    }
                    std::thread::sleep(REFILL_WAIT);
                }
            }
        }
    }
}

/// What the projector threads and the peer requests need of the running
/// server.
struct Running {
    server: ServerImpl,
    runtime: tokio::runtime::Handle,
    router: axum::Router,
}

/// The read models this node keeps as a voter.
pub(crate) struct VoterReads {
    /// The owned shards' database file; `None` keeps voter stores in memory.
    db: Option<PathBuf>,
    /// This node's owned shards and its voter shards together.
    view: Arc<ReadModel>,
    shards: Mutex<BTreeMap<u64, Arc<VoterShard>>>,
    /// Owned partitions whose boot left Raft entries to the exporter, which
    /// may hold them for as long as exporting is paused.
    deferred: BTreeSet<u64>,
    /// The pause signals of the exporters of this node's owned shards.
    exporters: BTreeMap<u64, Arc<ExportSignals>>,
    handouts: voter_copy::Handouts,
    /// The operator accepts owned stores that miss finished history.
    accept_loss: bool,
    running: OnceLock<Running>,
}

/// The file of partition `p`'s voter store, generation `g`. A copy from a
/// peer becomes the next generation.
fn generation_path(dir: &Path, p: u64, g: u64) -> PathBuf {
    dir.join(format!("{VOTER_PREFIX}p{p}.g{g}.sqlite"))
}

/// The start of the name of every voter store's files.
const VOTER_PREFIX: &str = "read-model.voter.";

/// Whether `name` is a file of a voter store. Only a member of a cluster has them.
pub(crate) fn is_voter_store(name: &str) -> bool {
    name.starts_with(VOTER_PREFIX)
}

/// The newest generation of `p`'s voter store in `dir`.
fn newest_generation(dir: &Path, p: u64) -> Option<u64> {
    let prefix = format!("{VOTER_PREFIX}p{p}.g");
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(|entry| {
            let name = entry.ok()?.file_name();
            let g = name.to_str()?.strip_prefix(&prefix)?;
            g.strip_suffix(".sqlite")?.parse().ok()
        })
        .max()
}

/// Deletes the files of `dir` whose name `matches`.
fn remove_files(dir: &Path, matches: impl Fn(&str) -> bool) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if entry.file_name().to_str().is_some_and(&matches) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Refuses the copy at `path` unless it holds everything up to its cursor and
/// closes the gap `missing`. The source proved its store complete before it
/// wrote the copy, but its engine can adopt a snapshot in between. Its exporter
/// then moves the cursor on, over the entries it skipped, so only the store's
/// own record, which is in the copy, tells.
fn check_copy(path: &Path, missing: MissingEntries) -> Result<(), String> {
    let copy = ReadStore::open(Some(path)).map_err(|e| format!("it does not open: {e}"))?;
    if copy.history_incomplete().map_err(|e| e.to_string())? {
        return Err("it misses finished history".to_string());
    }
    let cursor = copy.raft_cursor().map_err(|e| e.to_string())?;
    if cursor < Some(missing.needed) {
        return Err(format!(
            "it ends at entry {cursor:?}, entry {} is needed",
            missing.needed
        ));
    }
    Ok(())
}

/// Whether the owned shard of `p` lacks history for good, so only another
/// voter still has it: the shard was rebuilt without the history compacted out
/// of the journal or without its original dates, or this node caught up
/// through a snapshot that skipped entries.
/// With `accept_loss` the operator takes the store as it is, for good.
fn misses_history(p: u64, store: &ReadStore, accept_loss: bool) -> bool {
    let incomplete = store.history_incomplete().unwrap_or_else(|e| {
        tracing::error!(partition = p, "reading the read model's state failed: {e}");
        true
    });
    if !incomplete {
        return false;
    }
    if accept_loss && store.set_history_incomplete(false).is_ok() {
        tracing::warn!(
            partition = p,
            "NANOBPMN_READ_MODEL_LOSSY_REBUILD is set: this node's own read model counts as \
             complete although finished history may be missing from it or have new dates (#4603)"
        );
        return false;
    }
    tracing::warn!(
        partition = p,
        "this node's own read model misses finished history or its dates, after a rebuild or a \
         snapshot that skipped entries; it is replaced by a copy of a complete voter's (#4603)"
    );
    true
}

/// Whether this node keeps voter read models: [`REPLICAS_ENV`] asks for them and
/// it is a voter of a cluster. An `Err` is a setting that does not allow them. It
/// only reads settings, so a start can ask before it changes any data.
pub(crate) fn wanted(topology: &cluster::Topology) -> Result<bool, String> {
    // Observers and single nodes keep the read model they have.
    if !replicas_from_env()? || topology.is_single_node() || topology.is_local_observer() {
        return Ok(false);
    }
    Requirements {
        on_disk: crate::data_paths_from_env().1.is_some(),
        split_off: !nano_server_storage::split_history::enabled(),
        quorum: raft_enabled() && replication_mode_from_env() == ReplicationMode::Quorum,
        every_node_holds_every_partition: topology.every_node_hosts_every_partition(),
        retention_off: retention_from_env(0) == RetentionCfg::Off,
        local_exporter: matches!(ReadExporterCfg::from_env(), ReadExporterCfg::Sqlite),
    }
    .check()
    .map(|()| true)
}

impl VoterReads {
    /// `None` unless [`REPLICAS_ENV`] asks for voter read models and this
    /// node is a voter of a cluster.
    pub(crate) fn from_env(owned: &ReadModel, topology: &cluster::Topology) -> Option<Arc<Self>> {
        match wanted(topology) {
            Ok(true) => Some(Self::new(owned, resolve_data_paths().1)),
            Ok(false) => None,
            Err(e) => refuse_to_start(&e),
        }
    }

    pub(crate) fn new(owned: &ReadModel, db: Option<PathBuf>) -> Arc<Self> {
        let accept_loss = nano_server_storage::seglog::read_model_lossy_rebuild_enabled();
        Self::with_loss(owned, db, accept_loss)
    }

    fn with_loss(owned: &ReadModel, db: Option<PathBuf>, accept_loss: bool) -> Arc<Self> {
        let voter = Arc::new(Self {
            db,
            view: Arc::new(ReadModel::from_shards(owned.shards())),
            shards: Mutex::default(),
            deferred: owned.partitions_with_deferred_entries(),
            exporters: owned
                .shards()
                .iter()
                .filter_map(|(p, _)| Some((*p, owned.export_signals(*p)?)))
                .collect(),
            handouts: voter_copy::Handouts::default(),
            accept_loss,
            running: OnceLock::new(),
        });
        if let Some(dir) = voter.dir() {
            // Copies a previous run was writing or receiving.
            remove_files(&dir, |name| {
                name.starts_with(voter_copy::COPY_PREFIX)
                    || (is_voter_store(name) && name.contains(".incoming"))
            });
        }
        voter
    }

    /// Where the voter stores are, unless they are in memory.
    pub(crate) fn dir(&self) -> Option<PathBuf> {
        let db = self.db.as_ref()?;
        Some(match db.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir.to_path_buf(),
            _ => PathBuf::from("."),
        })
    }

    pub(crate) fn handouts(&self) -> &voter_copy::Handouts {
        &self.handouts
    }

    /// The owned and voter shards of this node as one read model.
    pub(crate) fn view(&self) -> &Arc<ReadModel> {
        &self.view
    }

    /// The routes a forwarded read runs through.
    pub(crate) fn router(&self) -> Option<axum::Router> {
        self.running.get().map(|r| r.router.clone())
    }

    fn shards(&self) -> MutexGuard<'_, BTreeMap<u64, Arc<VoterShard>>> {
        self.shards.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn shard(&self, p: u64) -> Option<Arc<VoterShard>> {
        self.shards().get(&p).cloned()
    }

    /// Starts filling incomplete stores from peers and measuring whether
    /// stores are current. Called once, inside the runtime, when the routes exist.
    pub(crate) fn start(&self, server: &ServerImpl, router: axum::Router) {
        let running = Running {
            server: server.clone(),
            runtime: tokio::runtime::Handle::current(),
            router,
        };
        if self.running.set(running).is_err() {
            return;
        }
        if let Some(voter) = &server.voter_reads {
            tokio::spawn(voter_copy::reap_abandoned(
                Arc::downgrade(voter),
                voter_copy::REAP_EVERY,
                voter_copy::ABANDONED,
            ));
        }
        for p in 0..server.engine.topology().num_partitions {
            let server = server.clone();
            tokio::spawn(async move {
                loop {
                    let from = Instant::now();
                    if server.voter_read_is_current(p, VERIFY_WAIT).await.is_ok()
                        && let Some(shard) = server.voter_reads.as_ref().and_then(|v| v.shard(p))
                    {
                        *shard.verified.lock().unwrap_or_else(|e| e.into_inner()) = Some(from);
                    }
                    tokio::time::sleep(VERIFY_EVERY).await;
                }
            });
        }
    }

    /// Replaces the projector's store with a copy of a complete voter's.
    /// Returns the node it came from. Blocks the calling thread.
    fn refill(
        &self,
        p: u64,
        missing: MissingEntries,
        projector: &mut VoterProjector,
    ) -> Result<u32, String> {
        let running = self.running.get().ok_or("the server is still starting")?;
        let dir = self
            .dir()
            .ok_or("this node keeps its read models in memory")?;
        let incoming = dir.join(format!("{VOTER_PREFIX}p{p}.incoming"));
        // A failed attempt's write-ahead log must not apply to the new file.
        ReadStore::delete_files(&incoming);
        let node = running
            .runtime
            .block_on(running.server.fetch_read_model(p, &incoming))?;
        self.adopt_copy(p, missing, projector, &dir, &incoming)
            .map_err(|e| format!("node {node}'s copy is not used: {e}"))?;
        Ok(node)
    }

    /// Replaces the projector's store with the copy at `incoming`, if that is
    /// complete, and shows it in the view.
    fn adopt_copy(
        &self,
        p: u64,
        missing: MissingEntries,
        projector: &mut VoterProjector,
        dir: &Path,
        incoming: &Path,
    ) -> Result<(), String> {
        if let Err(e) = check_copy(incoming, missing) {
            ReadStore::delete_files(incoming);
            return Err(e);
        }
        let current = newest_generation(dir, p).unwrap_or(0);
        let path = generation_path(dir, p, current + 1);
        std::fs::rename(incoming, &path).map_err(|e| e.to_string())?;
        ReadStore::delete_files(incoming);
        let store = ReadStore::open(Some(&path)).map(Arc::new).map_err(|e| {
            ReadStore::delete_files(&path);
            e.to_string()
        })?;
        let before = projector.replace_store(Arc::clone(&store)).map_err(|e| {
            store.delete_files_on_drop();
            e.to_string()
        })?;
        self.show(p, store);
        // A read admitted before this may still hold the old store.
        before.delete_files_on_drop();
        Ok(())
    }

    /// Opens `p`'s newest voter store, or an empty one.
    fn open_store(&self, p: u64) -> Result<Arc<ReadStore>, String> {
        let path = self.dir().map(|dir| {
            let newest = newest_generation(&dir, p).unwrap_or(1);
            for old in 0..newest {
                ReadStore::delete_files(&generation_path(&dir, p, old));
            }
            generation_path(&dir, p, newest)
        });
        ReadStore::open(path.as_deref())
            .map(Arc::new)
            .map_err(|e| format!("opening the voter read model failed: {e}"))
    }

    /// Makes `store` the one the view shows for `p`; returns the one before.
    fn show(&self, p: u64, store: Arc<ReadStore>) -> Option<Arc<ReadStore>> {
        let before = self.view.replace_shard(p, Arc::clone(&store));
        if before.is_none() {
            self.view.add_shard(p, store);
        }
        before
    }

    /// Starts `shard`'s projection into `p`'s voter store and shows that
    /// store in the view.
    fn project(self: &Arc<Self>, shard: &Arc<VoterShard>) -> Result<(), String> {
        self.start_projection(shard, true)
    }

    /// Starts `shard`'s projection into `p`'s voter store. With `show` the
    /// view shows that store before the projector thread starts: the thread
    /// can fetch a copy and show that at any time, and nothing may replace the
    /// copy afterwards. Without it the view keeps what it has until a copy
    /// arrives.
    fn start_projection(
        self: &Arc<Self>,
        shard: &Arc<VoterShard>,
        show: bool,
    ) -> Result<(), String> {
        let p = shard.partition;
        let store = self.open_store(p)?;
        let mut projector = VoterProjector::new(Arc::clone(&store))
            .map_err(|e| format!("reading the voter read model's cursor failed: {e}"))?;
        if self.db.is_some() {
            projector.await_copy_if_empty();
        }
        projector
            .restore_pause(&shard.tap)
            .map_err(|e| format!("reading the voter read model's pause failed: {e}"))?;
        shard.publish(&mut projector);
        let before = show.then(|| self.show(p, store));
        let (worker, voter) = (Arc::clone(shard), Arc::downgrade(self));
        let started = std::thread::Builder::new()
            .name(format!("voter-read-{p}"))
            .spawn(move || worker.run(&voter, projector));
        if let Err(e) = started {
            match before {
                Some(Some(before)) => drop(self.show(p, before)),
                Some(None) => drop(self.view.remove_shard(p)),
                None => {}
            }
            return Err(format!("starting the voter projection failed: {e}"));
        }
        #[cfg(test)]
        VOTER_WORKER_STARTED.with_borrow(|ran| {
            if let Some(ran) = ran {
                ran(self, p);
            }
        });
        Ok(())
    }

    /// Feeds `journal`, the replica engine of `p` that is about to start, to
    /// `p`'s projection. A replica rebuilt later continues the same store.
    pub(crate) fn attach(self: &Arc<Self>, p: u64, journal: &mut Journal) -> Result<(), String> {
        let mut shards = self.shards();
        if let Some(shard) = shards.get(&p) {
            journal.set_voter_tap(Arc::clone(&shard.tap));
            return Ok(());
        }
        let shard = VoterShard::new(p, VoterTap::new(DEFAULT_QUEUE_EVENTS));
        self.project(&shard)?;
        journal.set_voter_tap(Arc::clone(&shard.tap));
        shards.insert(p, shard);
        Ok(())
    }

    /// Whether `p`, which this node owns, is served from a voter store instead
    /// of its owned shard: the shard misses history for good. An operator who
    /// accepts that takes the shard back, unless a copy already replaced it.
    fn owned_is_replaced(&self, p: u64, owned: Option<&ReadStore>) -> bool {
        let generation = self
            .dir()
            .and_then(|dir| Some(generation_path(&dir, p, newest_generation(&dir, p)?)));
        let Some(path) = generation else {
            return owned.is_some_and(|store| misses_history(p, store, self.accept_loss));
        };
        let Some(store) = owned.filter(|_| self.accept_loss) else {
            return true;
        };
        match ReadStore::open(Some(&path)).and_then(|copy| copy.raft_cursor()) {
            Ok(None) => {}
            Ok(Some(_)) => return true,
            Err(e) => {
                tracing::error!(partition = p, "reading the voter read model failed: {e}");
                return true;
            }
        }
        if misses_history(p, store, true) {
            return true;
        }
        tracing::warn!(
            partition = p,
            "NANOBPMN_READ_MODEL_LOSSY_REBUILD is set and no copy ever arrived: this node's own \
             read model answers again (#4603)"
        );
        ReadStore::delete_files(&path);
        false
    }

    /// Watches the partition `journal` runs, which this node owns. Its
    /// exporter fills the owned shard; when the engine adopts a snapshot that
    /// skips entries, the owned shard misses them for good, so the partition
    /// then gets a voter store, filled from a peer. The store's file records
    /// that across restarts.
    pub(crate) fn attach_owned(self: &Arc<Self>, journal: &mut Journal) {
        let p = journal.partition_id();
        let applied = journal.last_journaled_entry();
        let owned = self.view.shard_for_partition(p);
        let shard = if self.owned_is_replaced(p, owned.as_deref()) {
            let shard = VoterShard::new(p, VoterTap::new(DEFAULT_QUEUE_EVENTS));
            // First the store, which knows where a pause in effect began.
            if let Err(e) = self.project(&shard) {
                tracing::error!(partition = p, "voter read model not started: {e}");
                return;
            }
            shard.tap.push_adopted(
                applied,
                journal.engine().exporting_phase(),
                journal.engine().exporting_revision(),
            );
            shard
        } else {
            // Boot has reconciled the owned shard with the journal, so it
            // holds everything the engine applied, except entries left to the
            // exporter: those move the cursor when they are projected.
            if let (Some(store), Some(index)) = (&owned, applied)
                && !self.deferred.contains(&p)
                && let Err(e) = store.cover_raft_index(index)
            {
                tracing::error!(
                    partition = p,
                    "recording the read model's position failed: {e}"
                );
            }
            let voter = Arc::downgrade(self);
            let on_gap = Box::new(move || {
                let Some(voter) = voter.upgrade() else {
                    return;
                };
                let Some(shard) = voter.shard(p) else {
                    return;
                };
                tracing::warn!(
                    partition = p,
                    "a snapshot skipped entries this node's own read model needs; it is \
                     replaced by a copy of a complete voter's (#4603)"
                );
                // The view keeps the owned shard until the copy replaces it: a
                // read that was admitted before the gap still finds its rows.
                if let Err(e) = voter.start_projection(&shard, false) {
                    tracing::error!(partition = p, "voter read model not started: {e}");
                }
            });
            Arc::new(VoterShard::over(
                p,
                VoterTap::watching(DEFAULT_QUEUE_EVENTS, applied, on_gap),
                owned,
                self.exporters.get(&p).cloned(),
            ))
        };
        journal.set_voter_tap(Arc::clone(&shard.tap));
        self.shards().insert(p, shard);
    }

    /// Whether `p`'s store here misses committed entries.
    pub(crate) fn misses_entries(&self, p: u64) -> bool {
        self.shard(p)
            .is_some_and(|s| s.current_progress().missing.is_some())
    }

    /// The newest hard exporting pause `p`'s voter projection on this node
    /// stopped at; `None` when it has none.
    pub(crate) fn pause_acknowledged(&self, p: u64) -> Option<u64> {
        self.shard(p)?.pause_acknowledged()
    }

    /// Makes the metrics' proof of every partition a fresh one.
    #[cfg(test)]
    pub(crate) fn note_all_verified(&self) {
        for shard in self.shards().values() {
            *shard.verified.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
            assert!(shard.is_verified());
        }
    }

    /// The `/metrics` lines of this node's voter read models.
    fn metrics(&self) -> String {
        use std::fmt::Write as _;
        let mut lines: [(&str, &str, &str, String); 6] = [
            (
                "complete",
                "gauge",
                "Whether this node's read model of the partition misses no \
              committed entries.",
                String::new(),
            ),
            (
                "current",
                "gauge",
                "Whether this node's read model of the partition was \
              recently proven complete and caught up.",
                String::new(),
            ),
            (
                "raft_index",
                "gauge",
                "Last Raft entry in this node's read model of the \
              partition.",
                String::new(),
            ),
            (
                "queued_events",
                "gauge",
                "Applied events waiting for the partition's \
              projection.",
                String::new(),
            ),
            (
                "queued_bytes",
                "gauge",
                "Estimated bytes of the applied events waiting for the \
              partition's projection.",
                String::new(),
            ),
            (
                "log_overruns_total",
                "counter",
                "Times log cleanup went ahead of the partition's \
              slow projection. Alert on any increase.",
                String::new(),
            ),
        ];
        for (p, shard) in self.shards().iter() {
            let progress = shard.current_progress();
            let values = [
                u64::from(progress.missing.is_none()),
                u64::from(shard.is_verified()),
                progress.cursor.unwrap_or(0),
                shard.tap.queued_events() as u64,
                shard.tap.queued_bytes() as u64,
                shard.tap.overruns(),
            ];
            for ((name, _, _, out), value) in lines.iter_mut().zip(values) {
                let _ = writeln!(
                    out,
                    "nanobpm_read_model_voter_{name}{{partition=\"{p}\"}} {value}"
                );
            }
        }
        let mut body = String::new();
        for (name, kind, help, values) in lines {
            let _ = write!(
                body,
                "# HELP nanobpm_read_model_voter_{name} {help}\n\
                 # TYPE nanobpm_read_model_voter_{name} {kind}\n{values}"
            );
        }
        body
    }
}

impl Drop for VoterReads {
    fn drop(&mut self) {
        let shards = self.shards.get_mut().unwrap_or_else(|e| e.into_inner());
        for shard in shards.values() {
            shard.tap.close();
        }
    }
}

impl ServerImpl {
    /// The newest hard pause of partition `p` that everything on this node
    /// that writes its read models stopped at: its exporter and its voter
    /// projection. `None` when nothing here writes one.
    pub(crate) fn exporting_pause_acknowledged(&self, p: u64) -> Option<u64> {
        let exporter = self.store.export_signals(p).map(|s| s.paused_ack());
        let voter = self
            .voter_reads
            .as_ref()
            .and_then(|v| v.pause_acknowledged(p));
        exporter.into_iter().chain(voter).min()
    }

    /// The log partition `p` is on: its promotion epoch and promoter. Not the
    /// term: an election keeps the log and the engine.
    fn voter_read_lineage(&self, member: &crate::raft::RaftPartition, p: u64) -> (u64, u64) {
        let lineage = self.local_read_lineage(member, p);
        (lineage.epoch, lineage.promoter)
    }

    /// Whether `member` still is `p`'s replica on this node, on the log
    /// `lineage` and with the leader's state in its engine.
    fn is_fenced_member(
        &self,
        member: &Arc<crate::raft::RaftPartition>,
        p: u64,
        lineage: (u64, u64),
    ) -> bool {
        self.raft
            .get(p)
            .is_some_and(|now| Arc::ptr_eq(&now, member))
            && !member.is_retired()
            && !self.promotion_adoption_pending(p)
            && !member.awaiting_leader_state()
            && self.voter_read_lineage(member, p) == lineage
    }

    pub(crate) fn voter_read_metrics(&self) -> String {
        self.voter_reads
            .as_ref()
            .map(|v| v.metrics())
            .unwrap_or_default()
    }

    /// Attaches `p`'s voter projection to `journal` when this node keeps voter
    /// read models. A failure is logged and leaves `p` without one: its reads
    /// go elsewhere, and replication is not affected.
    pub(crate) fn attach_voter_read(&self, p: u64, journal: &mut Journal) {
        let Some(voter) = &self.voter_reads else {
            return;
        };
        if self.engine.topology().is_local_observer() {
            return;
        }
        if let Err(e) = voter.attach(p, journal) {
            tracing::error!(partition = p, "voter read model not started: {e}");
        }
    }

    /// Proves that this node's voter store of `p` holds everything committed
    /// before the call: the replica applied through a leader-confirmed
    /// position, and the store covers what the replica applied.
    pub(crate) async fn voter_read_is_current(
        &self,
        p: u64,
        timeout: Duration,
    ) -> Result<(), String> {
        let shard = self
            .voter_reads
            .as_ref()
            .and_then(|v| v.shard(p))
            .ok_or_else(|| format!("this node keeps no read model of partition {p}"))?;
        if let Some(m) = shard.current_progress().missing {
            return Err(format!(
                "this node's read model of partition {p} is incomplete: it holds entries up \
                 to {:?} and needs {}",
                m.cursor, m.needed
            ));
        }
        // One member answers every question below: the fence, the applied
        // position and the wait for it. A replaced one starts its engine
        // empty, and "nothing applied" would admit any store.
        let member = self
            .raft
            .get(p)
            .ok_or_else(|| format!("partition {p}'s Raft group is not registered yet"))?;
        let lineage = self.voter_read_lineage(&member, p);
        self.partition_raft_fence(p, true, timeout)
            .await
            .map_err(|e| replica_read::ReadFenceError::into_http(e).1)?;
        let applied =
            replica_read::bounded_engine_turn(member.sm_engine(), |j| j.last_journaled_entry())
                .await?;
        let covered =
            tokio::task::spawn_blocking(move || shard.wait_covers(applied, timeout)).await;
        #[cfg(test)]
        if let Ok(replace) = VOTER_READ_BEFORE_RECHECK.try_with(Clone::clone) {
            replace(self, p);
        }
        match covered {
            Ok(true) if !self.is_fenced_member(&member, p, lineage) => Err(format!(
                "partition {p}'s replica on this node was replaced during the read"
            )),
            Ok(true) => Ok(()),
            Ok(false) => Err(format!(
                "this node's read model of partition {p} did not reach entry {applied:?} within \
                 {} ms",
                timeout.as_millis()
            )),
            Err(e) => Err(format!(
                "waiting for partition {p}'s read model failed: {e}"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_setting_is_owner_unless_voters_is_asked_for() {
        assert_eq!(parse_replicas(None), Ok(false));
        assert_eq!(parse_replicas(Some("")), Ok(false));
        assert_eq!(parse_replicas(Some("owner")), Ok(false));
        assert_eq!(parse_replicas(Some(" voters ")), Ok(true));
        assert!(parse_replicas(Some("all")).is_err());
    }

    fn apply(journal: &mut Journal, index: u64) {
        journal.begin_raft_entry();
        let _ = journal
            .commit_raft_entry(index, String::new())
            .expect("the entry commits");
    }

    #[test]
    fn a_replica_feeds_its_voter_store_and_a_rebuilt_one_continues_it() {
        let voter = VoterReads::new(&ReadModel::from_shards(Vec::new()), None);
        let mut journal = Journal::in_memory_partition(1);
        voter.attach(1, &mut journal).expect("attaches");
        apply(&mut journal, 1);
        apply(&mut journal, 3);
        let shard = voter.shard(1).expect("projected");
        assert!(shard.wait_covers(Some(3), Duration::from_secs(10)));
        assert!(voter.view().owns_partition(1));

        let mut rebuilt = Journal::in_memory_partition(1);
        voter.attach(1, &mut rebuilt).expect("attaches");
        for index in [1, 3, 4] {
            apply(&mut rebuilt, index);
        }
        assert!(shard.wait_covers(Some(4), Duration::from_secs(10)));
        assert_eq!(voter.view().shards()[0].1.exported_position(), 3);
        assert!(voter.shard(2).is_none());
    }

    #[test]
    fn voters_needs_quorum_full_replication_no_retention_no_split_and_the_local_store() {
        let met = Requirements {
            quorum: true,
            every_node_holds_every_partition: true,
            retention_off: true,
            local_exporter: true,
            on_disk: true,
            split_off: true,
        };
        assert_eq!(met.check(), Ok(()));
        for unmet in [
            Requirements {
                quorum: false,
                ..met
            },
            Requirements {
                every_node_holds_every_partition: false,
                ..met
            },
            Requirements {
                retention_off: false,
                ..met
            },
            Requirements {
                local_exporter: false,
                ..met
            },
            Requirements {
                on_disk: false,
                ..met
            },
            Requirements {
                split_off: false,
                ..met
            },
        ] {
            assert!(unmet.check().is_err(), "{unmet:?}");
        }
    }

    /// The owned shard is used until a snapshot skips entries, and that is
    /// remembered across a restart.
    #[test]
    fn an_owned_partition_that_skipped_entries_reports_itself_incomplete() {
        let dir = tempfile::tempdir().expect("a directory");
        let db = Some(dir.path().join("read-model.sqlite"));
        let store = Arc::new(ReadStore::open(None).expect("opens"));
        let owned = ReadModel::from_shards(vec![(0, Arc::clone(&store))]);
        let voter = VoterReads::new(&owned, db.clone());
        let mut journal = Journal::in_memory_partition(0);
        apply(&mut journal, 2);
        voter.attach_owned(&mut journal);
        let shard = voter.shard(0).expect("watched");
        assert!(shard.wait_covers(Some(2), Duration::ZERO));
        let resumed = nanobpmn_engine_core::ExportingPhase::Exporting;
        shard.tap.push_adopted(Some(2), resumed, 0);
        assert!(shard.intact_owned().is_some());

        shard.tap.push_adopted(Some(9), resumed, 0);
        assert!(!shard.wait_covers(Some(9), Duration::from_millis(300)));
        let needed = |s: &VoterShard| s.current_progress().missing.map(|m| m.needed);
        while needed(&shard).is_none() {
            std::thread::sleep(Duration::from_millis(5));
        }
        // A read admitted before the gap must not end up in an empty store.
        let shown = voter.view().shard_for_partition(0).expect("a shard");
        assert!(Arc::ptr_eq(&shown, &store));
        drop(voter);

        let voter = VoterReads::new(&owned, db);
        let mut journal = Journal::in_memory_partition(0);
        apply(&mut journal, 9);
        voter.attach_owned(&mut journal);
        let shard = voter.shard(0).expect("projected");
        while needed(&shard).is_none() {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!shard.is_verified());
    }

    fn phase(journal: &mut Journal, index: u64, revision: u64, pause: bool) {
        use nanobpmn_engine_core::ExportingPhase;
        journal.begin_raft_entry();
        let _ = journal
            .apply_command_at(
                nanobpmn_engine_core::Command::SetExportingPhase {
                    phase: if pause {
                        ExportingPhase::Paused
                    } else {
                        ExportingPhase::Exporting
                    },
                    revision,
                },
                1,
            )
            .expect("the phase is set");
        let _ = journal
            .commit_raft_entry(index, String::new())
            .expect("the entry commits");
    }

    /// A hard pause is acknowledged once the projection stopped at it. Reads
    /// then answer as of the pause, and the held entries follow the resume.
    #[test]
    fn a_hard_pause_is_acknowledged_and_holds_the_store_until_resume() {
        let voter = VoterReads::new(&ReadModel::from_shards(Vec::new()), None);
        let mut journal = Journal::in_memory_partition(1);
        voter.attach(1, &mut journal).expect("attaches");
        apply(&mut journal, 1);
        phase(&mut journal, 2, 7, true);
        apply(&mut journal, 3);
        let shard = voter.shard(1).expect("projected");
        assert!(shard.wait_covers(Some(3), Duration::from_secs(10)));
        assert_eq!(shard.current_progress().cursor, Some(2));
        assert_eq!(voter.pause_acknowledged(1), Some(7));
        phase(&mut journal, 4, 8, false);
        assert!(shard.wait_covers(Some(4), Duration::from_secs(10)));
        assert_eq!(shard.current_progress().cursor, Some(4));
    }

    /// Only the exporter knows where a paused owned shard stopped once the
    /// node restarted.
    #[test]
    fn an_owned_shard_covers_a_pause_its_exporter_acknowledged() {
        let store = Arc::new(ReadStore::open(None).expect("opens"));
        let owned = ReadModel::from_shards(vec![(0, store)]);
        owned.stage_boot_redelivery(
            0,
            vec![Event::RaftEntryApplied {
                index: 2,
                raft_state: String::new(),
                start_dispatch_rr: 0,
                at_ms: 1,
            }],
        );
        let voter = VoterReads::new(&owned, None);
        let mut journal = Journal::in_memory_partition(0);
        phase(&mut journal, 2, 7, true);
        voter.attach_owned(&mut journal);
        let shard = voter.shard(0).expect("watched");
        assert!(!shard.wait_covers(Some(2), Duration::ZERO));
        owned.export_signals(0).expect("signals").ack_paused(7);
        assert!(shard.wait_covers(Some(2), Duration::ZERO));
    }

    /// The projector thread can have a peer's copy in the view before the
    /// caller that started it goes on. That copy must stay.
    #[test]
    fn a_copy_that_arrives_at_once_is_not_replaced_by_the_empty_store() {
        for owned in [false, true] {
            let dir = tempfile::tempdir().expect("a directory");
            let store = Arc::new(ReadStore::open(None).expect("opens"));
            store.set_history_incomplete(true).expect("records");
            let shards = if owned { vec![(1, store)] } else { Vec::new() };
            let model = ReadModel::from_shards(shards);
            let voter = VoterReads::new(&model, Some(dir.path().join("read-model.sqlite")));
            let copy = Arc::new(ReadStore::open(None).expect("opens"));
            let arrived = Arc::clone(&copy);
            VOTER_WORKER_STARTED.set(Some(Box::new(move |voter, p| {
                voter.show(p, Arc::clone(&arrived));
            })));
            let mut journal = Journal::in_memory_partition(1);
            if owned {
                voter.attach_owned(&mut journal);
            } else {
                voter.attach(1, &mut journal).expect("attaches");
            }
            VOTER_WORKER_STARTED.set(None);
            let shown = voter.view().shard_for_partition(1).expect("a shard");
            assert!(Arc::ptr_eq(&shown, &copy), "owned: {owned}");
        }
    }

    /// An owned store rebuilt without the compacted history answers nothing
    /// and is handed to nobody, unless the operator accepts the loss.
    #[test]
    fn a_rebuilt_owned_store_that_misses_history_is_replaced() {
        let dir = tempfile::tempdir().expect("a directory");
        let store = Arc::new(ReadStore::open(None).expect("opens"));
        store.set_history_incomplete(true).expect("records");
        let owned = ReadModel::from_shards(vec![(0, Arc::clone(&store))]);
        let voter = VoterReads::new(&owned, Some(dir.path().join("read-model.sqlite")));
        let mut journal = Journal::in_memory_partition(0);
        apply(&mut journal, 5);
        voter.attach_owned(&mut journal);
        let shard = voter.shard(0).expect("projected");
        assert!(!shard.wait_covers(Some(5), Duration::from_millis(300)));
        assert!(shard.current_progress().missing.is_some());

        assert!(misses_history(0, &store, false));
        assert!(!misses_history(0, &store, true));
        assert!(!misses_history(0, &store, false), "accepted for good");
    }

    /// The first start leaves an empty voter store behind. Accepting the loss
    /// at the next one must still work, but never discard a copy.
    #[test]
    fn accepting_the_loss_on_a_later_start_takes_the_owned_store_back() {
        for copied in [false, true] {
            let dir = tempfile::tempdir().expect("a directory");
            let db = Some(dir.path().join("read-model.sqlite"));
            let store = Arc::new(ReadStore::open(None).expect("opens"));
            store.set_history_incomplete(true).expect("records");
            let owned = ReadModel::from_shards(vec![(0, Arc::clone(&store))]);
            let start = |accept_loss| {
                let voter = VoterReads::with_loss(&owned, db.clone(), accept_loss);
                let mut journal = Journal::in_memory_partition(0);
                apply(&mut journal, 5);
                voter.attach_owned(&mut journal);
                voter
            };
            drop(start(false));
            let generation = generation_path(dir.path(), 0, 1);
            assert!(generation.exists());
            if copied {
                let copy = ReadStore::open(Some(&generation)).expect("opens");
                copy.cover_raft_index(5).expect("records");
            }
            let voter = start(true);
            let shard = voter.shard(0).expect("attached");
            assert!(shard.wait_covers(Some(5), Duration::from_secs(10)));
            assert_eq!(shard.intact_owned().is_some(), !copied);
            assert_eq!(generation.exists(), copied);
            drop(voter);
            // Accepted for good.
            let voter = start(false);
            let shard = voter.shard(0).expect("attached");
            assert!(shard.wait_covers(Some(5), Duration::from_secs(10)));
        }
    }

    /// The store of a voter that restarts from a snapshot taken during a
    /// pause still answers as of the pause.
    #[test]
    fn a_restart_from_a_snapshot_taken_during_a_pause_keeps_the_store_complete() {
        for owned in [false, true] {
            let dir = tempfile::tempdir().expect("a directory");
            let db = Some(dir.path().join("read-model.sqlite"));
            let path = generation_path(dir.path(), 1, 1);
            let copy = ReadStore::open(Some(&path)).expect("opens");
            copy.cover_raft_index(1).expect("records");
            drop(copy);
            let attach = |voter: &Arc<VoterReads>, journal: &mut Journal| {
                if owned {
                    voter.attach_owned(journal);
                } else {
                    voter.attach(1, journal).expect("attaches");
                }
                voter.shard(1).expect("projected")
            };
            let model = || ReadModel::from_shards(Vec::new());

            let voter = VoterReads::new(&model(), db.clone());
            let mut journal = Journal::in_memory_partition(1);
            apply(&mut journal, 1);
            let shard = attach(&voter, &mut journal);
            phase(&mut journal, 5, 7, true);
            apply(&mut journal, 9);
            assert!(shard.wait_covers(Some(9), Duration::from_secs(10)));
            assert_eq!(shard.current_progress().cursor, Some(5));
            drop(voter);

            // The engine starts at entry 9, without the entries before it.
            let voter = VoterReads::new(&model(), db);
            let shard = attach(&voter, &mut journal);
            apply(&mut journal, 10);
            std::thread::sleep(STEP_WAIT * 2);
            assert_eq!(shard.current_progress().missing, None, "owned: {owned}");
            assert!(shard.wait_covers(Some(10), Duration::ZERO));
            assert_eq!(voter.pause_acknowledged(1), Some(7));
        }
    }

    /// The source's engine adopts a snapshot after the source proved its store
    /// and before it writes the copy. Its exporter then moves the cursor on.
    #[test]
    fn a_copy_that_misses_history_never_replaces_the_store() {
        let dir = tempfile::tempdir().expect("a directory");
        let db = Some(dir.path().join("read-model.sqlite"));
        let voter = VoterReads::new(&ReadModel::from_shards(Vec::new()), db);
        let mut projector = VoterProjector::new(voter.open_store(1).expect("opens"))
            .expect("reads the store's cursor");
        projector.await_copy_if_empty();
        let missing = projector.missing().expect("it waits for a copy");
        let source = ReadStore::open(Some(&dir.path().join("source.sqlite"))).expect("opens");
        let incoming = dir.path().join("read-model.voter.p1.incoming");
        let adopt = |projector: &mut VoterProjector| {
            assert!(source.copy_to(&incoming).expect("copies"));
            let adopted = voter.adopt_copy(1, missing, projector, dir.path(), &incoming);
            assert!(!incoming.exists());
            adopted
        };
        assert!(adopt(&mut projector).is_err(), "it ends before the gap");

        source.set_history_incomplete(true).expect("records");
        source.cover_raft_index(9).expect("records");
        assert!(adopt(&mut projector).is_err());
        assert_eq!(projector.missing(), Some(missing), "it still asks for one");
        assert!(voter.view().shard_for_partition(1).is_none());
        assert_eq!(newest_generation(dir.path(), 1), Some(1));

        source.set_history_incomplete(false).expect("records");
        adopt(&mut projector).expect("a complete copy is used");
        assert_eq!((projector.cursor(), projector.missing()), (Some(9), None));
        assert!(voter.view().owns_partition(1));
    }

    /// A read over several shards takes its stores first and opens each one's
    /// reader when it gets there. A copy can replace a store in between.
    #[test]
    fn a_read_that_holds_a_replaced_store_can_still_open_it() {
        let dir = tempfile::tempdir().expect("a directory");
        let db = Some(dir.path().join("read-model.sqlite"));
        let voter = VoterReads::new(&ReadModel::from_shards(Vec::new()), db);
        let source = ReadStore::open(Some(&dir.path().join("source.sqlite"))).expect("opens");
        source.cover_raft_index(9).expect("records");
        let missing = MissingEntries {
            cursor: None,
            needed: 5,
        };
        let mut projectors: Vec<_> = [1, 2]
            .into_iter()
            .map(|p| {
                let store = voter.open_store(p).expect("opens");
                voter.show(p, Arc::clone(&store));
                VoterProjector::new(store).expect("reads the store's cursor")
            })
            .collect();
        let read = voter.view().shards();
        for (p, projector) in [1, 2].into_iter().zip(&mut projectors) {
            let incoming = dir.path().join(format!("{VOTER_PREFIX}p{p}.incoming"));
            assert!(source.copy_to(&incoming).expect("copies"));
            voter
                .adopt_copy(p, missing, projector, dir.path(), &incoming)
                .expect("a complete copy is used");
        }
        for (p, store) in &read {
            store
                .with_read_conn(|_| Ok(()))
                .unwrap_or_else(|e| panic!("the read of partition {p} fails: {e}"));
        }
        drop(read);
        for p in [1, 2] {
            let old = generation_path(dir.path(), p, 1);
            assert!(!old.exists(), "its last reader deletes it");
            assert!(!ReadStore::terminal_archive_path(&old).exists());
            assert!(generation_path(dir.path(), p, 2).exists());
        }
    }

    /// Replaying the log gives other dates than a store an earlier release
    /// filled from its own clock, so an empty store starts from a copy.
    #[test]
    fn an_empty_voter_store_on_disk_waits_for_a_copy() {
        let dir = tempfile::tempdir().expect("a directory");
        let db = Some(dir.path().join("read-model.sqlite"));
        let voter = VoterReads::new(&ReadModel::from_shards(Vec::new()), db);
        let mut journal = Journal::in_memory_partition(1);
        voter.attach(1, &mut journal).expect("attaches");
        apply(&mut journal, 1);
        let shard = voter.shard(1).expect("projected");
        assert!(!shard.wait_covers(Some(1), Duration::from_millis(300)));
        let progress = shard.current_progress();
        assert_eq!(progress.cursor, None);
        assert_eq!(progress.missing.map(|m| m.needed), Some(0));
    }

    /// A paused exporter holds the boot tail, so its entries are not in the
    /// store although the engine applied them.
    #[test]
    fn entries_boot_left_to_the_exporter_are_not_counted_as_projected() {
        let marker = Event::RaftEntryApplied {
            index: 2,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms: 1,
        };
        for (tail, covered) in [
            (vec![marker], false),
            (vec![Event::DeploymentInstallStagingCleared {}], true),
            (Vec::new(), true),
        ] {
            let store = Arc::new(ReadStore::open(None).expect("opens"));
            let owned = ReadModel::from_shards(vec![(0, Arc::clone(&store))]);
            owned.stage_boot_redelivery(0, tail.clone());
            // The server takes the tail for its exporter first.
            assert_eq!(owned.take_boot_redelivery(0), tail);
            let voter = VoterReads::new(&owned, None);
            let mut journal = Journal::in_memory_partition(0);
            apply(&mut journal, 2);
            voter.attach_owned(&mut journal);
            let shard = voter.shard(0).expect("watched");
            assert_eq!(shard.wait_covers(Some(2), Duration::ZERO), covered);
            let refs: Vec<&Event> = tail.iter().collect();
            store.export(&refs).expect("projects");
            assert!(shard.wait_covers(Some(2), Duration::ZERO));
        }
    }

    #[test]
    fn a_discarded_store_leaves_no_file_behind() {
        let dir = tempfile::tempdir().expect("a directory");
        let path = generation_path(dir.path(), 1, 3);
        let store = ReadStore::open(Some(&path)).expect("opens");
        let files = || std::fs::read_dir(dir.path()).expect("lists").count();
        assert!(files() > 1, "the store has an archive");
        assert_eq!(newest_generation(dir.path(), 1), Some(3));
        drop(store);
        ReadStore::delete_files(&path);
        assert_eq!(files(), 0);
    }
}
