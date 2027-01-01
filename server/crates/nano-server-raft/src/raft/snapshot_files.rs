//! Snapshot files, the persisted snapshot pointer and the divergence marker.

use super::*;

/// File-backed [`SnapshotData`](RaftConfig::SnapshotData) so a partition snapshot
/// is serialized to / streamed from disk instead of being materialized as a
/// `Cursor<Vec<u8>>` in RAM. This keeps snapshot build, cache and transfer memory
/// bounded (a handful of chunk buffers) rather than holding a full multi-gigabyte
/// copy of every resident variable — *twice*, once for the returned reader and
/// once for the cached `current_snapshot` — per partition. That eager double copy
/// (`serde_json::to_vec` + `data.clone()`) was the "fat snapshot" the lean design
/// removes. The `path` rides along with the tokio [`File`](tokio::fs::File) so the
/// state machine can persist / reopen the exact file openraft hands back through
/// [`install_snapshot`](RaftStateMachine::install_snapshot).
///
/// The body is a [`GatedFile`], whose operations the owning member can refuse and
/// drain, and whose file it can close, at retirement (#4497, #4828). It is
/// `Unpin`, so the wrapper is too.
pub struct SnapshotFile {
    body: GatedFile,
    path: PathBuf,
    /// Set on the RECEIVE path only (#1488 review): the in-flight registration
    /// for this `incoming-*.tmp` file, taken by `install_snapshot` so the file
    /// is registered from its creation until its promotion rename — a
    /// concurrent build's reap can never delete it mid-receive.
    in_flight: Option<InFlightSnapshot>,
}

impl SnapshotFile {
    /// A snapshot body opened for reading (build/serve path): never in flight.
    pub(crate) async fn open(
        file: tokio::fs::File,
        path: PathBuf,
        gate: &super::halt::SnapshotGate,
    ) -> Self {
        Self {
            body: GatedFile::new(file.into_std().await, gate),
            path,
            in_flight: None,
        }
    }

    /// A receive-path `incoming-*.tmp` body, registered in flight from its
    /// creation until its promotion rename.
    pub(super) fn receiving(
        file: std::fs::File,
        path: PathBuf,
        in_flight: InFlightSnapshot,
        gate: &super::halt::SnapshotGate,
    ) -> Self {
        Self {
            body: GatedFile::new(file, gate),
            path,
            in_flight: Some(in_flight),
        }
    }

    /// The body's path on disk.
    #[cfg(test)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Test-only: the body's file, as an operation under way holds it.
    #[cfg(test)]
    pub(super) fn handle(&self) -> Arc<super::halt::GatedHandle> {
        Arc::clone(&self.body.file)
    }

    /// Splits into `(file, path, in_flight)` by value once every acknowledged
    /// write has landed, keeping the in-flight registration alive in the
    /// caller until it drops it. Fails if the last write did. The file leaves
    /// the gate, so the caller must hold the member's lifecycle lock.
    pub(super) async fn into_parts(
        mut self,
    ) -> std::io::Result<(std::fs::File, PathBuf, Option<InFlightSnapshot>)> {
        std::future::poll_fn(|cx| self.body.poll_drain(cx)).await?;
        Ok((self.body.file.take()?, self.path, self.in_flight))
    }
}

/// The largest single read or write a [`GatedFile`] buffers.
const MAX_GATED_IO: usize = 2 * 1024 * 1024;

/// A snapshot body whose file belongs to the member's
/// [`SnapshotGate`](super::halt::SnapshotGate) (#4497, #4828).
///
/// openraft moves snapshot chunks on tasks outside the engine lifecycle lock,
/// and `tokio::fs::File` acknowledges a write before its detached blocking
/// operation has run. So neither the lifecycle lock nor the handle can tell a
/// retirement that the last operation is over. Here the blocking operation
/// itself holds the file's lock: closing the gate waits for a started one, and
/// one that starts later is refused.
///
/// Like the tokio file, a write is acknowledged once it is handed to the
/// blocking pool; its error surfaces on the next operation.
struct GatedFile {
    file: Arc<super::halt::GatedHandle>,
    /// The outstanding operation: the bytes a read returned, none for a write.
    pending: Option<tokio::task::JoinHandle<std::io::Result<Vec<u8>>>>,
    /// Whether `pending` is a read.
    reading: bool,
    /// Bytes read from the file and not handed out yet.
    unread: std::io::Cursor<Vec<u8>>,
}

impl GatedFile {
    fn new(file: std::fs::File, gate: &super::halt::SnapshotGate) -> Self {
        Self {
            file: gate.adopt(file),
            pending: None,
            reading: false,
            unread: std::io::Cursor::default(),
        }
    }

    /// How far the file's cursor is ahead of the reader's.
    fn read_ahead(&self) -> u64 {
        (self.unread.get_ref().len() as u64).saturating_sub(self.unread.position())
    }

    /// Resolves once the outstanding operation, if any, is over.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let Some(pending) = self.pending.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let done = std::task::ready!(Pin::new(pending).poll(cx));
        self.pending = None;
        self.reading = false;
        let read = done.map_err(std::io::Error::other).flatten()?;
        self.unread = std::io::Cursor::new(read);
        Poll::Ready(Ok(()))
    }

    fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        use std::io::Read as _;
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.read_ahead() == 0 {
            if !self.reading {
                std::task::ready!(self.poll_drain(cx))?;
                let len = buf.remaining().min(MAX_GATED_IO);
                let file = Arc::clone(&self.file);
                self.reading = true;
                self.pending = Some(tokio::task::spawn_blocking(move || {
                    file.with(|file| {
                        let mut read = Vec::with_capacity(len);
                        file.take(len as u64).read_to_end(&mut read)?;
                        Ok(read)
                    })
                }));
            }
            std::task::ready!(self.poll_drain(cx))?;
        }
        // Nothing here is the end of the file.
        let n = self.unread.read(buf.initialize_unfilled())?;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }

    fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        use std::io::Seek as _;
        std::task::ready!(self.poll_drain(cx))?;
        let ahead = self.read_ahead() as i64;
        self.unread = std::io::Cursor::default();
        let chunk = buf.get(..MAX_GATED_IO).unwrap_or(buf).to_vec();
        let len = chunk.len();
        let file = Arc::clone(&self.file);
        self.pending = Some(tokio::task::spawn_blocking(move || {
            file.with(|mut file| {
                if ahead > 0 {
                    file.seek_relative(-ahead)?;
                }
                file.write_all(&chunk)?;
                Ok(Vec::new())
            })
        }));
        Poll::Ready(Ok(len))
    }

    fn start_seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<()> {
        use std::io::{Seek as _, SeekFrom};
        // As for the tokio file: the caller drains with `poll_complete`
        // first, so a seek can never move an outstanding operation.
        if self.pending.is_some() {
            return Err(std::io::Error::other(
                "an operation is outstanding; call poll_complete before start_seek",
            ));
        }
        let position = match position {
            SeekFrom::Current(by) => {
                SeekFrom::Current(by.saturating_sub_unsigned(self.read_ahead()))
            }
            absolute => absolute,
        };
        self.file.with(|mut file| file.seek(position))?;
        self.unread = std::io::Cursor::default();
        Ok(())
    }

    fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        use std::io::Seek as _;
        std::task::ready!(self.poll_drain(cx))?;
        let at = self.file.with(|mut file| file.stream_position())?;
        Poll::Ready(Ok(at.saturating_sub(self.read_ahead())))
    }
}

#[cfg(test)]
impl SnapshotFile {
    /// A send-side snapshot handle over `path` (raft_net transfer tests).
    pub(crate) async fn open_for_test(path: PathBuf) -> std::io::Result<Self> {
        let file = tokio::fs::File::open(&path).await?;
        Ok(Self::open(file, path, &Default::default()).await)
    }
}

impl tokio::io::AsyncRead for SnapshotFile {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        self.get_mut().body.poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for SnapshotFile {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.get_mut().body.poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.get_mut().body.poll_drain(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.get_mut().body.poll_drain(cx)
    }
}

impl tokio::io::AsyncSeek for SnapshotFile {
    fn start_seek(self: Pin<&mut Self>, position: std::io::SeekFrom) -> std::io::Result<()> {
        self.get_mut().body.start_seek(position)
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        self.get_mut().body.poll_complete(cx)
    }
}

/// A persisted snapshot: the metadata plus the on-disk path of the serialized
/// [`EngineSnapshot`] that reconstructs the engine directly (state-based, not
/// event-replay — its size tracks the live working set rather than growing with
/// every command ever applied, so the Raft log can be compacted without unbounded
/// memory growth). The body lives on disk (not a cached `Vec<u8>`) so holding the
/// current snapshot for the follower catch-up path costs a path, not a full copy
/// of the state in RAM.
#[derive(Debug, Clone)]
pub(super) struct StoredSnapshot {
    meta: SnapshotMeta,
    path: PathBuf,
}

impl StoredSnapshot {
    /// Pairs a published snapshot's metadata with its on-disk body.
    pub(crate) fn new(meta: SnapshotMeta, path: PathBuf) -> Self {
        Self { meta, path }
    }

    /// The snapshot's metadata (read-only: the published pointer never
    /// changes behind the publication lock).
    pub(crate) fn meta(&self) -> &SnapshotMeta {
        &self.meta
    }

    /// The snapshot body's path on disk.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Splits into `(meta, path)` by value.
    pub(crate) fn into_parts(self) -> (SnapshotMeta, PathBuf) {
        (self.meta, self.path)
    }
}

/// The durable pointer to a partition's current snapshot, persisted next to the
/// snapshot `.bin` as `current-snapshot.json`.
///
/// # Why this exists (the rejoin-brick bug)
///
/// By the Raft model the log is the source of truth, and boot used to rebuild
/// engine state by replaying the *full* durable log — so it unconditionally
/// deleted every on-disk snapshot as dead. That is only sound while the log is
/// never compacted. But openraft snapshots then **purges** the log (persisting a
/// `last_purged` marker and dropping every covered entry). After a purge the
/// snapshot is the ONLY source for the `[0, last_purged]` prefix; deleting it on
/// the next boot left openraft with a `last_purged` marker but no snapshot and no
/// entries below it, so hosting the partition failed with a degenerate
/// `expected [0, N), got [None, None)` log read and the partition never formed
/// its group (received zero traffic thereafter).
///
/// The pointer is written atomically once the `.bin` is fsync'd and **before**
/// openraft is allowed to purge the log the snapshot subsumes, so a restart can
/// always restore the exact state a subsequent purge relied on.
#[derive(Serialize, Deserialize)]
pub(super) struct PersistedSnapshotPtr {
    /// File name (not the full path) of the current snapshot `.bin`, resolved
    /// against the snapshot dir so the pointer survives a data-dir move.
    pub(super) file: String,
    pub(super) last_log_id: Option<LogId>,
    pub(super) last_membership: StoredMembership,
    /// Informational only since openraft 0.10 dropped `SnapshotMeta::snapshot_id`
    /// (#3399): still written so a pointer stays readable by an older build,
    /// never read back.
    #[serde(default)]
    pub(super) snapshot_id: String,
}

/// The informational snapshot id recorded in the pointer:
/// `<term>-<node>-<index>`, or `--` for an empty snapshot (the pre-0.10 id
/// minus its build counter).
pub(super) fn snapshot_id_of(meta: &SnapshotMeta) -> String {
    match &meta.last_log_id {
        Some(last) => format!(
            "{}-{}-{}",
            last.leader_id.term, last.leader_id.node_id, last.index
        ),
        None => "--".to_string(),
    }
}

/// Re-serializes an installed snapshot body at `path` (fsync'd, replaced
/// atomically by the streaming writer) after this replica amended its state
/// (#3927 review: a carried `subscription-process-id-v1` latch). The header is
/// stamped at the format the amended state requires, exactly as a locally
/// built Raft snapshot is, so the body this replica forwards is self-describing.
pub(super) fn rewrite_installed_snapshot_body(
    path: &Path,
    covered: u64,
    body: nanobpmn_engine_core::EngineSnapshot,
) -> std::io::Result<std::fs::File> {
    let header = nano_server_storage::seglog::snapshot_envelope_header_line(
        path.parent().unwrap_or_else(|| Path::new(".")),
        body.state.snapshot_format_version(),
    )?;
    let (control, instances) =
        nano_server_storage::snapstream::StreamingCapture::deferred(body).into_parts();
    // The returned handle was fsynced and is still open on the promoted
    // body: the caller derives the publication identity from it (#3927).
    nano_server_storage::snapstream::write_streaming_snapshot_retaining(
        nano_server_storage::snapstream::StreamWrite {
            path,
            header_line: &header,
            covered_events: covered,
            base_id: None,
            control,
            instances,
            cold: &[],
            read_cold: |_key| {
                Err(std::io::Error::other(
                    "an installed snapshot body has no cold tier",
                ))
            },
            // The installed body is self-contained: nothing is spilled.
            resolve_spilled: |_snap| Ok(()),
            control_only: false,
        },
    )
}

pub(super) fn snapshot_ptr_path(dir: &Path) -> PathBuf {
    dir.join("current-snapshot.json")
}

/// Moves a diverged replica's snapshot aside (#1664) so a rebuild cannot
/// restore its possibly diverged state, while keeping it for forensics: BOTH
/// the pointer and the `.bin` body it names are renamed under a
/// `diverged-<index>-` prefix. Every reclamation path (the constructor sweep,
/// [`reap_superseded_snapshots`], the `incoming-*` sweep) only touches
/// `snap-*` / `incoming-*` / the live pointer, so quarantined artifacts are
/// never reclaimed in a durable snapshot dir. (A VOLATILE member's whole dir is
/// throwaway by definition and is removed on retirement; forensics retention
/// is a durable-dir guarantee.)
pub(super) fn quarantine_snapshot_ptr(dir: &Path, index: u64) {
    let ptr = snapshot_ptr_path(dir);
    if !ptr.is_file() {
        return;
    }
    // Body first: once the pointer is gone a sweep may treat the body as an
    // unreferenced `snap-*` file.
    if let Some(stored) = read_snapshot_ptr(dir)
        && let Some(name) = stored.path.file_name().and_then(|n| n.to_str())
    {
        let aside = dir.join(quarantined_name(index, name));
        if let Err(e) = std::fs::rename(&stored.path, &aside) {
            tracing::error!(target: super::LOG_TARGET, path = ?stored.path, error = %e, "could not quarantine a diverged snapshot body");
        }
    }
    let aside = dir.join(quarantined_name(index, "current-snapshot.json"));
    if let Err(e) = std::fs::rename(&ptr, &aside) {
        tracing::error!(target: super::LOG_TARGET, ?ptr, error = %e, "could not quarantine a diverged snapshot pointer");
    }
}

/// The ONE canonical location of a partition's crash-durable divergence
/// marker (#1691). Every bootstrap constructor resolves it through this
/// function, so a fresh receiver, a durable member and a single-voter durable
/// boot of the same partition all publish, look up and clear the SAME file:
///
/// - anchored at the engine journal's durable segmented-log directory
///   (`journal_durable_dir`) when it has one — stable per partition across
///   boots regardless of whether this boot's RAFT log is durable — else at
///   the member's snapshot directory (a volatile journal has no durable state
///   to fence);
/// - namespaced by `partition_id`, because owned journals opened from one
///   `SharedWriter` share a single directory: an un-namespaced marker would
///   let one partition's resync clear a sibling's fence, or a sibling's
///   divergence refuse a healthy partition's boot.
///
/// Its name matches no reclamation sweep (`snap-*` / `incoming-*` / the live
/// pointer), so it survives every reap until an authoritative leader resync
/// is durably installed.
pub(super) fn divergence_marker_path(
    journal_durable_dir: Option<&Path>,
    snapshot_dir: &Path,
    partition_id: u64,
) -> PathBuf {
    journal_durable_dir
        .unwrap_or(snapshot_dir)
        .join(format!("divergence-marker-p{partition_id}.json"))
}

/// The marker's directory (for creation and the dir fsync that makes a
/// rename/unlink durable).
pub(super) fn marker_parent(marker: &Path) -> std::io::Result<&Path> {
    marker.parent().ok_or_else(|| {
        std::io::Error::other(format!("divergence marker {marker:?} has no parent dir"))
    })
}

/// Durably records `d` at `marker` (#1691): tmp write + fsync + rename + dir
/// fsync, so a crash after the fail-stop can never resume the diverged
/// journal. The staging file is derived from the (partition-namespaced)
/// marker name, so sibling partitions sharing a directory never collide.
pub(super) fn write_divergence_marker(marker: &Path, d: &Divergence) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(d)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let dir = marker_parent(marker)?;
    std::fs::create_dir_all(dir)?;
    let tmp = divergence_marker_staging_path(marker);
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        nano_server_storage::durable_fs::sync_file(&f)?;
    }
    std::fs::rename(&tmp, marker)?;
    sync_dir(dir)
}

/// The staging file a marker publication writes before its atomic rename:
/// derived from the partition-namespaced marker path (plus the process id).
pub(super) fn divergence_marker_staging_path(marker: &Path) -> PathBuf {
    let mut name = marker.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".tmp-{}", std::process::id()));
    marker.with_file_name(name)
}

/// Fsyncs `dir` so a rename/unlink in it is durable; failures propagate (a
/// swallowed directory fsync would report a non-durable fence as durable).
/// The crate's one directory barrier: the Raft log store uses it too. On
/// Windows it refuses a filesystem not proven to persist directory entries, so
/// the log is never purged on an unproven publication (#4059).
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    nano_server_storage::durable_fs::sync_dir_proven(dir)
}

/// Makes a (re)created member directory durable: fsyncs `dir` itself and
/// then its parent, so the directory entry survives power loss (#4303).
/// Fails closed when either barrier fails or `dir` has no parent.
pub(super) fn sync_member_dir_barrier(dir: &Path) -> std::io::Result<()> {
    sync_dir(dir)?;
    let parent = dir.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{} has no parent directory to sync", dir.display()),
        )
    })?;
    sync_dir(parent)
}

/// Establishes the boot-time divergence fence (#1691), failing closed: when
/// the detailed marker cannot be published (e.g. a full disk), it falls back
/// to an EMPTY marker file at the marker path — a create needs no data
/// blocks — which [`read_divergence_marker`] reads as an undecodable marker
/// and therefore still refuses the boot.
pub(super) fn persist_divergence_fence(marker: &Path, d: &Divergence) -> std::io::Result<()> {
    let Err(detailed) = write_divergence_marker(marker, d) else {
        return Ok(());
    };
    let fallback = (|| {
        let marker_file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(marker)?;
        nano_server_storage::durable_fs::sync_file(&marker_file)?;
        sync_dir(marker_parent(marker)?)
    })();
    match fallback {
        Ok(()) => Err(std::io::Error::other(format!(
            "detailed divergence marker failed ({detailed}); an empty fail-closed marker was \
             published instead"
        ))),
        Err(e) => Err(std::io::Error::other(format!(
            "divergence marker failed ({detailed}) and so did the fallback fence ({e})"
        ))),
    }
}

/// Reads the durable divergence marker (#1691). An unreadable/undecodable
/// marker still means "diverged": it fails closed as a marker of unknown
/// detail rather than being ignored.
pub(super) fn read_divergence_marker(marker: &Path) -> Option<Result<Divergence, String>> {
    // `symlink_metadata`, not `exists()`: a lookup error other than NotFound
    // must fail closed rather than read as "no marker".
    match std::fs::symlink_metadata(marker) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => return Some(Err(format!("marker lookup failed: {e}"))),
        Ok(_) => {}
    }
    Some(
        std::fs::read(marker)
            .map_err(|e| e.to_string())
            .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string())),
    )
}

/// Clears the divergence marker (#1691) once an authoritative leader snapshot
/// is durably installed, fsyncing the directory so the unlink is durable.
pub(super) fn clear_divergence_marker(marker: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(marker) {
        Ok(()) => {}
        // Still sync below: a retry must complete an earlier failed barrier.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    sync_dir(marker_parent(marker)?)
}

/// A boot REFUSED because the partition's crash-durable divergence marker
/// (#1691) is present: its local journal/snapshot is known to have diverged
/// from the replicated history, so the replica must not start as a voter or
/// state machine over it. Typed (downcast it from the bootstrap's
/// `anyhow::Error`) and operator-actionable: [`Display`](std::fmt::Display)
/// names the partition, the marker and the remedy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DivergedBootRefused {
    /// The refused partition.
    pub partition_id: u64,
    /// The canonical marker file that refused the boot.
    pub marker: PathBuf,
    /// The recorded divergence, or why the marker could not be decoded (an
    /// undecodable marker still refuses — it fails closed).
    pub divergence: Result<Divergence, String>,
}

impl std::fmt::Display for DivergedBootRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "partition {}: refusing to boot from known-diverged local state (",
            self.partition_id
        )?;
        match &self.divergence {
            Ok(d) => write!(f, "{d}")?,
            Err(e) => write!(f, "unreadable divergence marker: {e}")?,
        }
        write!(
            f,
            "; marker {:?}). Remedy: wipe this partition's local data (journal and Raft \
             state) and rejoin the group, or resync it from the leader's snapshot; the \
             marker is cleared only by an authoritative resync (#1691)",
            self.marker
        )
    }
}

impl std::error::Error for DivergedBootRefused {}

/// The engine journal's durable dir every bootstrap constructor feeds to
/// [`divergence_marker_path`] (#1691): the single input that makes all of
/// them resolve the same marker for a partition.
pub(super) async fn journal_durable_dir(engine: &DeepthiHandle) -> Option<PathBuf> {
    engine
        .with(|j| j.durable_dir().map(Path::to_path_buf))
        .await
}

/// The boot-time divergence gate (#1691), run by EVERY bootstrap constructor
/// BEFORE any fallible setup (snapshot-dir creation, log-store open): a setup
/// failure must never abort construction before a known-diverged journal is
/// fenced. Resolves the partition's canonical marker
/// ([`divergence_marker_path`]) and, when it is present, fences the engine
/// (`abort_raft_entry`) and fails closed with a typed [`DivergedBootRefused`]
/// — a refused member is never hosted, and with no Raft member registered the
/// server's direct (non-Raft) write paths would otherwise append to the very
/// known-diverged journal this refusal protects. The journal's fence fails
/// every command closed until the operator remedy (wipe + rejoin, or a leader
/// resync). No marker → `Ok(())` and construction proceeds.
///
/// This is the pre-construction half of the gate; [`PartitionStateMachine`]'s
/// own `refuse_diverged_boot` re-checks the same marker at boot-state restore
/// (a no-op by then), so the gate also holds for any construction path that
/// does not call here first.
pub(super) async fn refuse_diverged_boot_before_setup(
    engine: &DeepthiHandle,
    journal_durable_dir: Option<&Path>,
    snapshot_dir: &Path,
    partition_id: u64,
) -> anyhow::Result<()> {
    let marker = divergence_marker_path(journal_durable_dir, snapshot_dir, partition_id);
    if let Some(divergence) = read_divergence_marker(&marker) {
        engine.with(|journal| journal.abort_raft_entry()).await;
        return Err(DivergedBootRefused {
            partition_id,
            marker,
            divergence,
        }
        .into());
    }
    Ok(())
}

/// The name a diverged snapshot artifact is quarantined under (#1664): a
/// prefix no reclamation sweep matches.
pub(super) fn quarantined_name(index: u64, original: &str) -> String {
    format!("diverged-{index}-{original}")
}

/// The generation a snapshot file name belongs to (#1473): the `g<N>` infix a
/// member stamps into every artifact it publishes (`snap-g<N>-<idx>.bin` /
/// `snap-installed-g<N>-<idx>.bin`). A member reopening a durable snapshot dir
/// continues in generation `N+1`, so two generations of one partition never
/// target the same file name on the shared dir. A pre-#1473 (un-tagged) name
/// parses as generation 0, so the first post-upgrade member continues at 1.
pub(super) fn snapshot_generation_of(file_name: &str) -> u64 {
    let body = file_name
        .strip_prefix("snap-installed-")
        .or_else(|| file_name.strip_prefix("snap-"))
        .unwrap_or(file_name);
    body.strip_prefix('g')
        .and_then(|rest| rest.split('-').next())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0)
}

/// Atomically persist the current-snapshot pointer (temp write + fsync + rename +
/// directory fsync) so it is crash-durable before the caller returns.
pub(super) fn write_snapshot_ptr(dir: &Path, stored: &StoredSnapshot) -> std::io::Result<()> {
    let file = stored
        .path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "snapshot path has no file name",
            )
        })?
        .to_string();
    let ptr = PersistedSnapshotPtr {
        file,
        last_log_id: stored.meta.last_log_id,
        last_membership: stored.meta.last_membership.clone(),
        snapshot_id: snapshot_id_of(&stored.meta),
    };
    let bytes = serde_json::to_vec(&ptr)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp = dir.join(format!("current-snapshot.json.tmp-{}", std::process::id()));
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        nano_server_storage::durable_fs::sync_file(&f)?;
    }
    std::fs::rename(&tmp, snapshot_ptr_path(dir))?;
    // fsync the directory so the rename is durable. Failures propagate: the
    // caller reaps the superseded snapshot body only after this returns Ok, so
    // a swallowed error could leave a recovered pointer naming a reaped file.
    sync_dir(dir)
}

/// Publishes a snapshot covering `last_log_id` in `dir` (a body file plus the
/// durable pointer naming it), for tests outside the `raft` module (#4497).
#[cfg(test)]
pub(crate) fn publish_test_snapshot(dir: &Path, last_log_id: LogId) {
    let path = dir.join(format!("snap-{}.bin", last_log_id.index));
    std::fs::write(&path, b"x").expect("write snapshot body");
    let meta = SnapshotMeta {
        last_log_id: Some(last_log_id),
        last_membership: StoredMembership::default(),
    };
    write_snapshot_ptr(dir, &StoredSnapshot::new(meta, path)).expect("write snapshot pointer");
}

/// Read the durable current-snapshot pointer, returning the [`StoredSnapshot`] it
/// names iff the referenced `.bin` is physically present.
pub(super) fn read_snapshot_ptr(dir: &Path) -> Option<StoredSnapshot> {
    let bytes = std::fs::read(snapshot_ptr_path(dir)).ok()?;
    let ptr: PersistedSnapshotPtr = serde_json::from_slice(&bytes).ok()?;
    let path = dir.join(&ptr.file);
    if !path.is_file() {
        return None;
    }
    Some(StoredSnapshot {
        meta: SnapshotMeta {
            last_log_id: ptr.last_log_id,
            last_membership: ptr.last_membership,
        },
        path,
    })
}

/// The single source of truth for where a durable partition keeps its
/// snapshots relative to its log dir (#2241: a probe that guessed the layout
/// read the wrong directory).
pub(super) fn snapshot_dir_of(log_dir: &Path) -> std::path::PathBuf {
    log_dir.join("snapshots")
}

/// The log id the snapshot published in `snapshot_dir` covers, iff its
/// pointer parses and the body it names is present (#4497).
///
/// Purge authorization reads this, so the pointer it reads must be durable: a
/// concurrent publish may have renamed the pointer without yet syncing the
/// directory. The directory is synced after the read; a sync failure returns
/// `None`, leaving the durable purge floor unchanged.
pub(crate) fn published_snapshot_log_id(snapshot_dir: &Path) -> Option<LogId> {
    let id = read_snapshot_ptr(snapshot_dir).and_then(|s| s.meta.last_log_id)?;
    sync_dir(snapshot_dir).ok()?;
    Some(id)
}

/// The log index the durable snapshot of the partition whose LOG dir is
/// `log_dir` covers (read from its `snapshots/` subdirectory, the layout
/// `bootstrap_member` uses), iff its pointer parses AND the `.bin` body it
/// names is physically present (`None` otherwise). Used by the #2241 upgrade
/// repair to verify a legacy owner's compaction really left a snapshot behind
/// before stamping the partition-0 marker.
pub fn durable_snapshot_index(log_dir: &Path) -> Option<u64> {
    read_snapshot_ptr(&snapshot_dir_of(log_dir)).and_then(|s| s.meta.last_log_id.map(|id| id.index))
}

/// What a hand-off target's durable member directory positively holds
/// (#4303), as decided by [`probe_handoff_target_dir`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandoffTargetDir {
    /// Nothing of any lineage was installed or replicated: no published
    /// snapshot pointer, no log entry and no commit marker. The member never
    /// held a voting membership, so the directory may be discarded.
    Unseeded,
    /// A published, readable snapshot of the transferred lineage (at this
    /// log index) whose body is present: the member must be resumed from it.
    Seeded(u64),
}

/// Fallible, fail-closed probe of a hand-off target's durable member
/// directory `log_dir` (#4303). Unlike [`durable_snapshot_index`], which
/// folds every read error into `None`, this returns `Err` for anything it
/// cannot positively classify — an unreadable or malformed snapshot pointer,
/// a pointer naming a missing body, an unreadable directory or commit
/// marker, or replicated log entries without a published snapshot — so the
/// caller leaves such state untouched instead of discarding a directory that
/// may hold the sole voter's log.
pub fn probe_handoff_target_dir(log_dir: &Path) -> std::io::Result<HandoffTargetDir> {
    use std::io::{Error, ErrorKind};
    let entries = match std::fs::read_dir(log_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(HandoffTargetDir::Unseeded),
        Err(e) => return Err(e),
    };
    let snap_dir = snapshot_dir_of(log_dir);
    match std::fs::read(snapshot_ptr_path(&snap_dir)) {
        Ok(bytes) => {
            let ptr: PersistedSnapshotPtr = serde_json::from_slice(&bytes)
                .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
            if !snap_dir.join(&ptr.file).is_file() {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "the snapshot pointer in {} names a missing body {}",
                        snap_dir.display(),
                        ptr.file
                    ),
                ));
            }
            let Some(id) = ptr.last_log_id else {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    format!(
                        "the snapshot pointer in {} has no log id",
                        snap_dir.display()
                    ),
                ));
            };
            return Ok(HandoffTargetDir::Seeded(id.index));
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    // No published snapshot: the directory is unseeded only if it holds no
    // replicated log entry and no commit marker either.
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let is_log =
            name == "log.ndjson" || (name.starts_with("seg-") && name.ends_with(".ndjson"));
        if is_log && entry.metadata()?.len() > 0 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!(
                    "{} holds replicated log entries but no published snapshot",
                    log_dir.display()
                ),
            ));
        }
        if name == "state.json" {
            let bytes = std::fs::read(entry.path())?;
            if !bytes.is_empty() {
                let state: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|e| Error::new(ErrorKind::InvalidData, e))?;
                let Some(state) = state.as_object() else {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "{} holds a state.json that is not an object",
                            log_dir.display()
                        ),
                    ));
                };
                // Any non-null history marker (a commit or a purge point)
                // means the directory held a lineage: never unseeded.
                for marker in ["committed", "last_purged"] {
                    if state.get(marker).is_some_and(|c| !c.is_null()) {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            format!(
                                "{} records `{marker}` but no published snapshot",
                                log_dir.display()
                            ),
                        ));
                    }
                }
            }
        }
    }
    Ok(HandoffTargetDir::Unseeded)
}

/// Whether hosting `log_dir`'s durable on-disk log would hit a **purge-hole** —
/// the case where a node that was down longer than the leader's log-retention
/// window rejoins with a committed index beyond what its local snapshot covers,
/// while the log entries needed to replay that gap have already been purged.
///
/// # Why this exists (purge-hole → snapshot fallback, issue #111)
///
/// On boot openraft's `get_initial_state` replays `(last_applied, committed]` from
/// the log to rebuild the state machine up to the durable commit point. `apply`'s
/// snapshot restores `last_applied`; the durable store filters every entry at or
/// below `last_purged` on open. So when `last_purged >= last_applied.next_index()`
/// **and** `committed > last_applied`, the very first entry the reapply needs is
/// physically gone: openraft raises a defensive `LogIndexNotFound (want:N …)` and
/// the partition **fails to host** (a rejoining node then silently runs its owned
/// groups only, dropping its replica groups — degraded RF + a peer AppendEntries
/// storm). The Raft-correct recovery is to discard the unusable local log and
/// **install a fresh snapshot from the current leader**, so the caller hosts the
/// member as an empty receiver (`log_dir = None`) instead of resuming on-disk.
///
/// This is a server-side detection that maps cleanly onto openraft 0.10's
/// `loosen-follower-log-revert` + app-side snapshot transport (issue #111): once
/// migrated, the follower may revert to an empty log without panicking the leader,
/// and this helper becomes deletable.
///
/// Returns `false` (host on-disk normally) when there is no committed marker, when
/// the snapshot already covers the committed point (no gap to replay), or when the
/// retained log tail still holds the reapply range (the common brief-restart case).
pub fn durable_log_has_purge_hole(log_dir: &Path) -> bool {
    let (committed, last_purged) = crate::raft_logstore::peek_committed_and_purged(log_dir);
    // A fresh/empty durable dir (nothing committed) hosts normally.
    let Some(committed) = committed else {
        return false;
    };
    // The snapshot `apply` will restore covers `[.., last_applied]`.
    let last_applied =
        read_snapshot_ptr(&snapshot_dir_of(log_dir)).and_then(|s| s.meta.last_log_id);
    // Snapshot already at/after the commit point ⇒ boot reapply is a no-op ⇒ no hole.
    if last_applied
        .map(|a| a.index >= committed.index)
        .unwrap_or(false)
    {
        return false;
    }
    // The reapply needs `[last_applied.next_index() .. committed]`; its first entry
    // is `last_applied.index + 1` (or `0` when there is no snapshot). Those entries
    // are physically absent iff the durable purge marker has advanced to or past
    // that first index (the store drops everything `<= last_purged` on open).
    let needed_first = last_applied.map(|a| a.index + 1).unwrap_or(0);
    last_purged
        .map(|p| p.index >= needed_first)
        .unwrap_or(false)
}

/// The last log id the member directory `log_dir` holds on disk, in its log or
/// its published snapshot (#4684); `None` when it holds nothing. Read before
/// the member is hosted, so a node can tell its peers what it has.
pub fn durable_log_tip(log_dir: &Path) -> std::io::Result<Option<LogId>> {
    if !log_dir.try_exists()? {
        return Ok(None);
    }
    let snapshot = read_snapshot_ptr(&snapshot_dir_of(log_dir)).and_then(|s| s.meta.last_log_id);
    let log = crate::raft_logstore::RaftLogStore::open(log_dir)?.last_log_id();
    Ok(snapshot.max(log))
}

/// Whether the member directory `log_dir` proves that a hand-off moved the
/// vote to `me` (#4684): its newest membership, in the log or the published
/// snapshot, names `me` as the only voter. A leader appends that membership
/// only once the joint one before it committed, and nothing commits without
/// `me` from there on. A learner's or a joint membership proves nothing, and
/// neither does one in an unfinished copy of a leader's log (#5131).
pub fn durable_sole_voter(log_dir: &Path, me: NodeId) -> std::io::Result<bool> {
    let sole = durable_membership(log_dir)?.is_some_and(|m| {
        let configs = m.membership().get_joint_config();
        configs.len() == 1 && configs.iter().all(|c| c.len() == 1 && c.contains(&me))
    });
    if !sole {
        return Ok(false);
    }
    Ok(match crate::raft_logstore::peek_copy_evidence(log_dir)? {
        Some(copy) => !copy.is_unfinished_at(durable_log_tip(log_dir)?),
        None => true,
    })
}

/// Every voter of the newest membership the member directory `log_dir` holds,
/// of both halves of a joint one, in order. Empty without a membership.
pub fn durable_voters(log_dir: &Path) -> std::io::Result<Vec<NodeId>> {
    Ok(
        durable_membership(log_dir)?
            .map_or_else(Vec::new, |m| m.membership().voter_ids().collect()),
    )
}

/// The newest membership in the log or the published snapshot of `log_dir`.
fn durable_membership(log_dir: &Path) -> std::io::Result<Option<StoredMembership>> {
    if !log_dir.try_exists()? {
        return Ok(None);
    }
    // An installed snapshot may be newer than the membership the log retains.
    let log = crate::raft_logstore::RaftLogStore::open(log_dir)?.last_membership()?;
    let snapshot = read_snapshot_ptr(&snapshot_dir_of(log_dir)).map(|s| s.meta.last_membership);
    Ok(match (log, snapshot) {
        (Some(l), Some(s)) => Some(if l.log_id() >= s.log_id() { l } else { s }),
        (m, None) | (None, m) => m,
    })
}

/// The replication state journaled in each [`Event::RaftEntryApplied`] record
/// (#1405): the applied log id and the membership in effect after it. Opaque to
/// engine-core (carried as a JSON string), decoded only here.
///
/// `digest` (ADR 0066 slice 5, #1664) is this replica's chain digest AFTER the
/// entry. Additive on the wire: a pre-#1664 record decodes with `None` (the
/// chain re-bases at the next entry), and a pre-#1664 reader ignores it.
///
/// `journaled_index` (#4603) is set only by the adoption of a snapshot that
/// ends in blank entries: the last entry before them, read back by
/// [`journaled_index`]. Additive in the same way.
#[derive(Serialize, Deserialize)]
pub(super) struct JournaledRaftState {
    log_id: LogId,
    membership: StoredMembership,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<EntryDigest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    journaled_index: Option<u64>,
}

impl JournaledRaftState {
    /// The last applied entry this record seeds.
    pub(crate) fn log_id(&self) -> LogId {
        self.log_id
    }

    /// The membership as of that entry, by value.
    pub(crate) fn into_membership(self) -> StoredMembership {
        self.membership
    }

    /// This replica's chain digest after the entry, if recorded.
    #[cfg(test)]
    pub(crate) fn digest(&self) -> Option<EntryDigest> {
        self.digest
    }
}

/// Serializes the [`JournaledRaftState`] for `log_id` + `membership` (+ the
/// entry's chain digest, when the replica computed one).
pub(super) fn journaled_raft_state(
    log_id: LogId,
    membership: &StoredMembership,
    digest: Option<EntryDigest>,
) -> std::io::Result<String> {
    adopted_raft_state(log_id, membership, digest, None)
}

/// [`journaled_raft_state`] of an adopted snapshot that covers `log_id`, whose
/// last entry that is not blank is `journaled` (`None`: not known).
pub(super) fn adopted_raft_state(
    log_id: LogId,
    membership: &StoredMembership,
    digest: Option<EntryDigest>,
    journaled: Option<u64>,
) -> std::io::Result<String> {
    serde_json::to_string(&JournaledRaftState {
        log_id,
        membership: membership.clone(),
        digest,
        journaled_index: journaled.filter(|index| *index < log_id.index),
    })
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}
