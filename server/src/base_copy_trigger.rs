//! `POST /debug/base-copy?dest=<dir>` (#4329, ADR 0074 step I2): writes a
//! consistent offline base copy of this single node, with every partition, into
//! the local directory `dest`, without stopping the node. Opt-in (`NANOBPMN_DEBUG_BASE_COPY=1`):
//! it is an operator/test hook until the standby protocol of ADR 0074 drives
//! it. The copy holds the journal's checkpoint permit, so no checkpoint and
//! no compaction runs while it reads; see
//! [`nano_server_storage::basecopy`].
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use nano_server_storage::basecopy::{self, BaseCopySources, CopyStage};
use nano_server_storage::seglog::SegShared;

pub(crate) const ENABLE_ENV: &str = nano_server_storage::handover::DEBUG_ENV;
/// Test hook: the read model as it stood at the barrier is written here (with
/// several partitions, each shard at the name a node derives for it from this).
const REFERENCE_ENV: &str = "NANOBPMN_DEBUG_BASE_COPY_REFERENCE";
/// Test hook: once the copy has started writing, this file is created and
/// the copy waits (at most [`HOLD_MAX`]) until it is removed.
const HOLD_ENV: &str = "NANOBPMN_DEBUG_BASE_COPY_HOLD";
const HOLD_MAX: Duration = Duration::from_secs(60);
/// The WAL budget of a pinned store, in bytes (default 1 GiB).
const WAL_BUDGET_ENV: &str = "NANOBPMN_BASE_COPY_WAL_BUDGET_BYTES";

/// How long the copy waits for the read model to project the newest
/// snapshot's coverage before it gives up.
const EXPORT_WAIT: Duration = Duration::from_secs(60);

/// A partition and its read-model shard.
type Shard = (u64, Arc<nanobpmn_read_model::ReadStore>);
type Shards = Vec<Shard>;

/// The node's own journal and stores, which a copy is taken of.
pub(crate) struct Source {
    pub(crate) shared: Arc<SegShared>,
    pub(crate) store: Arc<crate::ReadModel>,
    /// Partition 0's engine, which a go-live drains (#4333).
    pub(crate) engine: crate::deepthi::DeepthiHandle,
}

static SOURCE: OnceLock<Source> = OnceLock::new();

/// The history-archive directory resolved at startup, which the running
/// node's pruner and cold reads use.
static ARCHIVE: OnceLock<basecopy::ArchiveBinding> = OnceLock::new();

/// The SQLite stores the node opened beside the read model (variable
/// spill, variable store), at the paths it opened them: name in the copy,
/// path on the source.
static STORES: Mutex<Vec<(String, PathBuf)>> = Mutex::new(Vec::new());

/// Pins the startup-resolved archive directory the copy captures, with
/// the id the read model knows it by (recorded in the manifest).
pub(crate) fn pin_archive(archive: basecopy::ArchiveBinding) {
    let _ = ARCHIVE.set(archive);
}

/// Records a SQLite store the node opened, for the copy.
pub(crate) fn pin_store(name: &str, path: &Path) {
    let mut stores = STORES.lock().unwrap_or_else(|e| e.into_inner());
    if !stores.iter().any(|(n, _)| n == name) {
        stores.push((name.to_string(), path.to_path_buf()));
    }
}

pub(crate) fn enabled() -> bool {
    nano_server_storage::handover::debug_enabled()
}

/// Registers the single-partition segmented journal the copy reads.
pub(crate) fn register(
    shared: Arc<SegShared>,
    store: Arc<crate::ReadModel>,
    engine: crate::deepthi::DeepthiHandle,
) {
    if enabled() || crate::standby::source_enabled() {
        // Before the first compaction: the standby's hold is back in place
        // (#4543).
        crate::standby::restore_source_state(&shared.dir);
        let _ = SOURCE.set(Source {
            shared,
            store,
            engine,
        });
    }
}

/// Registers the segmented journal of a single node with several partitions
/// (#4343). Only the debug route copies it: the standby protocol follows one
/// partition, so [`registered`] refuses such a source.
pub(crate) fn register_partitions(
    shared: Arc<SegShared>,
    store: Arc<crate::ReadModel>,
    engine: crate::deepthi::DeepthiHandle,
) {
    if enabled() {
        let _ = SOURCE.set(Source {
            shared,
            store,
            engine,
        });
    }
}

#[derive(serde::Deserialize)]
pub(crate) struct Query {
    dest: String,
}

/// The copy's sources: the paths the running node uses (#4329 review), but
/// for the documents, which [`take`] pins (#4454).
fn sources(shards: &[Shard]) -> Result<BaseCopySources, String> {
    let mut sources = BaseCopySources::default();
    for (partition, shard) in shards {
        let Some(read_model) = shard.path() else {
            return Err("base copy refused: the read model is in memory\n".into());
        };
        let name = if shards.len() == 1 {
            sources.read_model = read_model.to_path_buf();
            "read-model.sqlite".to_string()
        } else {
            basecopy::shard_file(*partition)
        };
        if let Some(archive) = shard.terminal_archive() {
            sources.sqlite.push((
                basecopy::terminal_archive_file(&name),
                archive.to_path_buf(),
            ));
        }
    }
    for (name, path) in STORES.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        if path.exists() {
            sources.sqlite.push((name.clone(), path.clone()));
        }
    }
    if let Some(archive) = ARCHIVE.get() {
        sources
            .external
            .push((basecopy::HISTORY_ARCHIVE_LABEL.into(), archive.dir.clone()));
        sources.history_archive_id = Some(archive.id);
    }
    sources.wal_budget_bytes = wal_budget_bytes();
    Ok(sources)
}

/// How large a pinned store's WAL may grow before its reader gives up.
pub(crate) fn wal_budget_bytes() -> u64 {
    std::env::var(WAL_BUDGET_ENV)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .filter(|b| *b > 0)
        .unwrap_or(basecopy::DEFAULT_WAL_BUDGET_BYTES)
}

/// The copy's eligibility check plus every path it reads (journal, read
/// model, SQLite stores, external directories), run before anything is
/// cleared so a refusal can never come after a deletion (#4330 review).
/// Errs when no source is registered, no shard exists, or [`sources`]
/// refuses (e.g. an in-memory read model): the caller must not clear.
pub(crate) fn cleanup_preflight() -> Result<Vec<PathBuf>, (axum::http::StatusCode, String)> {
    let (source, shard) = registered()?;
    let sources = sources(&[(0, shard)]).map_err(|msg| (axum::http::StatusCode::CONFLICT, msg))?;
    let mut paths = protected_paths(&source.shared.dir, &sources);
    paths.extend(crate::documents::store().local_dir().map(Path::to_path_buf));
    paths.extend(live_roots());
    Ok(paths)
}

/// Live storage roots the copy does not read but a cleanup must never
/// delete: the console workspace, the projects root and the extensions
/// root, which may be configured independently of the data dir (#4330
/// review).
pub(crate) fn live_roots() -> Vec<PathBuf> {
    #[cfg(feature = "console")]
    {
        vec![
            nano_server_console::workspace::workspace_dir(),
            nano_server_console::projects::projects_root(),
            nano_server_console::extensions::extensions_root(),
        ]
    }
    #[cfg(not(feature = "console"))]
    {
        Vec::new()
    }
}

/// The paths a copy with `sources` reads from the journal at `journal`;
/// derived from the same [`BaseCopySources`] the copy uses, so the two
/// cannot drift.
fn protected_paths(journal: &Path, sources: &BaseCopySources) -> Vec<PathBuf> {
    let mut paths = vec![journal.to_path_buf(), sources.read_model.clone()];
    paths.extend(sources.sqlite.iter().map(|(_, p)| p.clone()));
    paths.extend(sources.external.iter().map(|(_, p)| p.clone()));
    paths
}

/// The source and every read-model shard of it, in partition order.
fn copy_source() -> Result<(&'static Source, Shards), (axum::http::StatusCode, String)> {
    let source = SOURCE.get().ok_or_else(|| {
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "base copy unavailable (needs the segmented journal of a single node and \
             NANOBPMN_DEBUG_BASE_COPY=1 or, with one partition, NANOBPMN_STANDBY_SOURCE=1)\n"
                .to_string(),
        )
    })?;
    Ok((source, source.store.shards()))
}

/// The source of a standby, which has one partition, and its shard.
pub(crate) fn registered()
-> Result<(&'static Source, Arc<nanobpmn_read_model::ReadStore>), (axum::http::StatusCode, String)>
{
    use axum::http::StatusCode;
    let (source, _) = copy_source()?;
    if source.shared.partitions() > 0 {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "a standby source needs a single partition (NANOBPMN_PARTITIONS=1)\n".into(),
        ));
    }
    let Some(shard) = source.store.shard_for_partition(0) else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "base copy unavailable: no read-model shard for partition 0\n".into(),
        ));
    };
    Ok((source, shard))
}

/// The test hooks (see [`REFERENCE_ENV`], [`HOLD_ENV`]).
fn stage(shards: &[Shard], stage: CopyStage) {
    match stage {
        CopyStage::Pinned => {
            let Some(path) = std::env::var_os(REFERENCE_ENV) else {
                return;
            };
            for (partition, shard) in shards {
                let to =
                    crate::shard_db_path(Some(Path::new(&path)), *partition, shards.len() == 1);
                if let (Some(from), Some(to)) = (shard.path(), to)
                    && let Err(e) = basecopy::reference_copy(from, &to)
                {
                    tracing::warn!("base copy reference: {e}");
                }
            }
        }
        CopyStage::Copying => {
            if let Some(path) = std::env::var_os(HOLD_ENV) {
                let path = PathBuf::from(path);
                let _ = std::fs::write(&path, b"");
                let held = Instant::now();
                while path.exists() && held.elapsed() < HOLD_MAX {
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
        }
    }
}

pub(crate) async fn route(
    axum::extract::Query(q): axum::extract::Query<Query>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    // The debug route stays opt-in: enabling the standby source registers
    // SOURCE too, but its copies go only through the secret-gated listener.
    if !enabled() {
        return (
            axum::http::StatusCode::NOT_FOUND,
            format!("base copy debug route disabled (set {ENABLE_ENV}=1)\n"),
        )
            .into_response();
    }
    let started = Instant::now();
    match take(PathBuf::from(q.dest)).await {
        Ok(m) => {
            let bytes: u64 = m.files.iter().map(|f| f.bytes).sum();
            format!(
                "base_position={} snapshot_covered={} files={} bytes={} elapsed_ms={}\n",
                m.base_position,
                m.snapshot_covered,
                m.files.len(),
                bytes,
                started.elapsed().as_millis()
            )
            .into_response()
        }
        Err((status, msg)) => (status, msg).into_response(),
    }
}

/// Ends the recording of document changes on drop, however the copy ended
/// (a cancelled request included), unless a standby is held.
struct EndUnheldDocuments;

impl Drop for EndUnheldDocuments {
    fn drop(&mut self) {
        crate::standby::end_unheld_documents();
    }
}

/// Runs `work` on a blocking thread, which owns `guard` until `work` is done
/// and then hands it over. A caller cancelled meanwhile cannot stop `work`, so
/// a guard of its own would clean up too early, before a late `work` started.
async fn blocking_with_guard<G, T>(
    guard: G,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(T, G), tokio::task::JoinError>
where
    G: Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let guard = guard;
        (work(), guard)
    })
    .await
}

/// The position the read model must have reached for a base copy of the journal
/// at `dir`: the newest snapshot (R >= C), and `documents_at`, the head when the
/// copy pinned its documents.
pub(crate) fn must_cover(
    dir: &Path,
    documents_at: u64,
) -> Result<u64, (axum::http::StatusCode, String)> {
    basecopy::latest_snapshot_covered(dir)
        .map(|c| c.max(documents_at))
        .map_err(|e| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                format!("{e}\n"),
            )
        })
}

/// What to do about a read model that is behind.
pub(crate) const CATCH_UP: &str = "Attach again once the read model has caught up. If it does not \
     catch up, look for \"read-model export failed\" in the source's log";

/// Why no base copy was taken: after `waited`, the read model at `exported` has
/// not reached `covered` ([`must_cover`]), or a long operation keeps it busy.
pub(crate) fn uncovered(head: u64, exported: u64, covered: u64, waited: Duration) -> String {
    let waited = waited.as_secs();
    if exported >= covered {
        return format!(
            "base copy refused: after a wait of {waited} s, the source's read model is still busy \
             with a long operation. No copy was taken, and the source serves on. Attach again later"
        );
    }
    let behind = head.saturating_sub(exported);
    format!(
        "base copy refused: after a wait of {waited} s, the source's read model is still {behind} \
         events behind its journal. A base copy must hold the newest snapshot and document \
         changes, up to position {covered}, but the read model is at position {exported}. No copy \
         was taken, and the source serves on. {CATCH_UP}"
    )
}

/// Writes a base copy of this node into `dest` (the debug route above, and
/// the standby source's outbox, #4330).
pub(crate) async fn take(
    dest: PathBuf,
) -> Result<basecopy::Manifest, (axum::http::StatusCode, String)> {
    use axum::http::StatusCode;
    let (source, shards) = copy_source()?;
    let mut sources = sources(&shards).map_err(|msg| (StatusCode::CONFLICT, msg))?;
    let started = Instant::now();
    let internal = |e: &dyn std::fmt::Display| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("base copy: {e}\n"),
        )
    };
    let journal = Arc::clone(&source.shared);
    let position = move || {
        journal
            .total_events
            .load(std::sync::atomic::Ordering::Acquire)
    };
    let head = position.clone();
    // Recording document changes outlives this copy only for a standby.
    let (pinned, _unheld) = blocking_with_guard(EndUnheldDocuments, move || {
        crate::documents::store().pin_for_copy(Arc::new(position))
    })
    .await
    .map_err(|e| internal(&e))?;
    let pinned = pinned.map_err(|e| internal(&e.detail()))?;
    // The links may hold changes made up to now, so the copy's position must
    // not be below it.
    let documents_at = if pinned.is_some() { head() } else { 0 };
    // Kept until the copy is done.
    let mut held = None;
    if let Some(p) = pinned {
        let (files, from) = (p.held.files(), p.from);
        let onto = files.clone();
        sources.documents = Some(basecopy::DocumentsSource {
            store: p.store,
            pinned: files,
            settle: Arc::new(move |base| match crate::documents::store().tail() {
                Some(tail) => tail.replay_onto(&onto, from, base),
                None => Err(std::io::Error::other("no local document store")),
            }),
        });
        held = Some(p.held);
    }
    // No checkpoint, seal or compaction while the copy pins the journal.
    let permit = source.shared.checkpoint_permit().await;
    let covered = must_cover(&source.shared.dir, documents_at)?;
    // With several partitions the copy itself waits for every shard to reach
    // the end of the journal, which is past both.
    let partitioned = source.shared.partitions() > 0;
    // Only polled: a wait for the connection of a busy store has no bound.
    while !partitioned
        && shards.iter().any(|(_, s)| {
            s.try_exported_position()
                .is_none_or(|at| (at as u64) < covered)
        })
    {
        if started.elapsed() > EXPORT_WAIT {
            let head = source.shared.total_events.load(Ordering::Acquire);
            let exported = tokio::task::spawn_blocking(move || {
                shards.iter().try_fold(head, |least, (_, s)| {
                    crate::standby::read_model_position(s).map(|at| at.min(least))
                })
            })
            .await
            .map_err(|e| internal(&e))??;
            let why = uncovered(head, exported, covered, started.elapsed());
            tracing::warn!("{why}");
            return Err((StatusCode::SERVICE_UNAVAILABLE, format!("{why}\n")));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let shared = Arc::clone(&source.shared);
    let result = tokio::task::spawn_blocking(move || {
        let _held = held;
        let stage = |s| stage(&shards, s);
        match shards.first() {
            Some((_, shard)) if !partitioned => {
                basecopy::create_base_copy(&shared, permit, shard, &dest, &sources, &stage)
            }
            _ => {
                basecopy::create_multi_base_copy(&shared, permit, &shards, &dest, &sources, &stage)
            }
        }
    })
    .await;
    match result {
        Ok(Ok(m)) => {
            let bytes: u64 = m.files.iter().map(|f| f.bytes).sum();
            tracing::info!(
                base_position = m.base_position,
                snapshot_covered = m.snapshot_covered,
                files = m.files.len(),
                bytes,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "base copy written"
            );
            Ok(m)
        }
        Ok(Err(e)) => Err((StatusCode::CONFLICT, format!("{e}\n"))),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("base copy task failed: {e}\n"),
        )),
    }
}

/// The configured history archive a base copy is adopted under (#4329): only
/// a directory archive is copied, so only it has a path-derived id to
/// translate to.
pub(crate) fn archive_binding(
    target: Option<&crate::ArchiveTarget>,
) -> Option<basecopy::ArchiveBinding> {
    match target {
        Some(crate::ArchiveTarget::Dir(dir)) => Some(basecopy::ArchiveBinding {
            dir: dir.clone(),
            id: crate::history_archive_identity(target),
        }),
        _ => None,
    }
}

/// The directories a base copy may have been restored into: the journal's and
/// the read model's, once each (#4329).
fn copy_dirs(journal: Option<&Path>, db: Option<&Path>) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    for path in [journal, db].into_iter().flatten() {
        let dir = basecopy::parent_dir(path).to_path_buf();
        if !dirs.contains(&dir) {
            dirs.push(dir);
        }
    }
    dirs
}

/// The history archive's writer lock, held until the process ends.
static ARCHIVE_LOCK: OnceLock<std::fs::File> = OnceLock::new();

/// How long a start waits for another process to let go of the archive: a
/// source that just handed over still has to restart into its fenced mode.
const ARCHIVE_WAIT: Duration = Duration::from_secs(10);

/// Takes the history archive directory for this process, so two single nodes
/// never write one archive (#4333); one that another node holds ends the
/// process. Where the file system cannot lock, a node that takes part in a
/// handover refuses to start, any other warns and starts as before.
fn hold_archive(dir: &Path, single_node: bool, data_dirs: &[PathBuf]) {
    let started = Instant::now();
    let lock = loop {
        match nano_server_storage::handover::lock_archive(dir, single_node) {
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    && started.elapsed() < ARCHIVE_WAIT =>
            {
                std::thread::sleep(Duration::from_millis(100));
            }
            other => break other,
        }
    };
    let handover = || {
        crate::standby::source_enabled()
            || data_dirs
                .iter()
                .any(|d| !matches!(nano_server_storage::handover::load(d), Ok(None)))
    };
    match lock {
        Ok(lock) => {
            let _ = ARCHIVE_LOCK.set(lock);
        }
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock || handover() => {
            crate::standby::refuse_boot(&format!("history archive: {e}"));
        }
        Err(e) => tracing::warn!("cannot lock the history archive {}: {e}", dir.display()),
    }
}

/// Which stores this process's settings open.
pub(crate) fn configured_layout() -> basecopy::StoreLayout {
    let partitions = crate::partition_count_from_env();
    let resolved = crate::layout_group::resolve_from_env();
    basecopy::StoreLayout {
        segmented: crate::seglog::segmented_enabled(),
        partitions,
        // An invalid topology is refused by the start itself; it is no reason
        // to adopt a copy first. The first node of a growing cluster opens a
        // single node's files before it converts them (#4337).
        single_node: resolved
            .is_ok_and(|r| r.topology.is_single_node() || (r.growing && r.topology.node_id == 0)),
    }
}

/// Locks `dir` for this serving node. A directory that took over from a
/// source opens only with the stores it took over (#4333).
pub(crate) fn lock_for_serving(
    dir: &Path,
    journal: Option<&Path>,
    db: Option<&Path>,
) -> std::io::Result<std::fs::File> {
    let documents = crate::documents::store();
    let lock = nano_server_storage::basecopy_transfer::lock_data_dir_for_serving(dir, || {
        basecopy::check_layout(dir, journal, db, configured_layout(), documents.local_dir())
    })?;
    documents.note_changes_in(dir);
    Ok(lock)
}

/// Checks every directory a base copy may have been restored into, before any
/// store is opened or changed (#4329). A copy cut off mid-way, or one that
/// fails its checksums or is not the store the node is configured to open,
/// ends the process. A verified copy's check is retired
/// by the check itself, so a crash later in this start is harmless. Adopting a
/// copy translates its read model's history-archive provenance to the archive
/// this node is configured with.
pub(crate) fn check_restored_copies(journal: Option<&Path>, db: Option<&Path>) {
    let archive = archive_binding(crate::archive_target_from_env().as_ref());
    let layout = configured_layout();
    if let Some(crate::ArchiveTarget::Dir(dir)) = crate::archive_target_from_env() {
        // A member shares the archive with the others, so also the first one of a
        // growing cluster does: they could not start otherwise (#4337).
        let alone = crate::layout_group::resolve_from_env()
            .is_ok_and(|r| r.topology.is_single_node());
        hold_archive(&dir, alone, &copy_dirs(journal, db));
    }
    for dir in copy_dirs(journal, db) {
        let checked = basecopy::check_store_paths(&dir, journal, db, layout)
            .and_then(|()| basecopy::startup_check(&dir, archive.as_ref()));
        if let Err(e) = checked {
            tracing::error!("{}: {e}", dir.display());
            eprintln!("nanobpm: refusing to start on {}: {e}", dir.display());
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use super::{blocking_with_guard, uncovered};

    /// #5070: the refusal says how far behind the read model is and what to do,
    /// and does not call one that is only busy behind.
    #[test]
    fn the_coverage_refusal_names_its_cause_and_what_to_do() {
        let wait = std::time::Duration::from_secs(60);
        let behind = uncovered(100, 40, 90, wait);
        for part in [
            "after a wait of 60 s",
            "still 60 events behind its journal",
            "up to position 90",
            "at position 40",
            "once the read model has caught up",
        ] {
            assert!(behind.contains(part), "{part:?} in {behind}");
        }
        let busy = uncovered(100, 90, 90, wait);
        assert!(busy.contains("still busy"), "{busy}");
        assert!(!busy.contains("behind"), "{busy}");
    }

    struct Guard(mpsc::Sender<&'static str>);

    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.send("cleaned up");
        }
    }

    /// A copy cancelled while its blocking part runs is cleaned up after that
    /// part, not before it (#4454).
    #[test]
    fn a_cancelled_caller_is_cleaned_up_after_its_blocking_work() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (events, seen) = mpsc::channel();
        let (go, wait) = mpsc::channel::<()>();
        let (started, running) = mpsc::channel();
        let guard = Guard(events.clone());
        rt.block_on(async {
            let mut task = Box::pin(blocking_with_guard(guard, move || {
                started.send(()).unwrap();
                wait.recv().unwrap();
                events.send("worked").unwrap();
            }));
            std::future::poll_fn(|cx| {
                assert!(task.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            running.recv().unwrap();
        });
        assert!(seen.try_recv().is_err(), "nothing cleaned up yet");
        go.send(()).unwrap();
        assert_eq!(seen.recv().unwrap(), "worked");
        assert_eq!(seen.recv().unwrap(), "cleaned up");
    }
}
