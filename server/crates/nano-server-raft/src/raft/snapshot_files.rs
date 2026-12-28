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
/// A body opened for reading delegates to a tokio file. A body being received is
/// a [`GatedFile`], whose writes the owning member can refuse and drain at
/// retirement (#4497). Both are `Unpin`, so the wrapper is `Unpin` too and can be
/// pin-projected with [`Pin::new`].
pub struct SnapshotFile {
    body: SnapshotBody,
    path: PathBuf,
    /// Set on the RECEIVE path only (#1488 review): the in-flight registration
    /// for this `incoming-*.tmp` file, taken by `install_snapshot` so the file
    /// is registered from its creation until its promotion rename — a
    /// concurrent build's reap can never delete it mid-receive.
    in_flight: Option<InFlightSnapshot>,
}

enum SnapshotBody {
    /// Build/serve path: read-only.
    Serving(tokio::fs::File),
    /// Receive path: write-only, through the member's receive gate.
    Receiving(GatedFile),
}

impl SnapshotFile {
    /// A snapshot body opened for reading (build/serve path): never in flight.
    pub(crate) fn open(file: tokio::fs::File, path: PathBuf) -> Self {
        Self {
            body: SnapshotBody::Serving(file),
            path,
            in_flight: None,
        }
    }

    /// A receive-path `incoming-*.tmp` body, registered in flight from its
    /// creation until its promotion rename, and written only through `gate`.
    pub(super) fn receiving(
        file: std::fs::File,
        path: PathBuf,
        in_flight: InFlightSnapshot,
        gate: Arc<super::halt::ReceiveGate>,
    ) -> Self {
        Self {
            body: SnapshotBody::Receiving(GatedFile {
                file: Arc::new(file),
                gate,
                pending: None,
            }),
            path,
            in_flight: Some(in_flight),
        }
    }

    /// The body's path on disk.
    #[cfg(test)]
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Splits into `(file, path, in_flight)` by value once every acknowledged
    /// write has landed, keeping the in-flight registration alive in the
    /// caller until it drops it. Fails if the last write did.
    pub(super) async fn into_parts(
        self,
    ) -> std::io::Result<(std::fs::File, PathBuf, Option<InFlightSnapshot>)> {
        let file = match self.body {
            SnapshotBody::Serving(file) => file.into_std().await,
            SnapshotBody::Receiving(mut file) => {
                std::future::poll_fn(|cx| file.poll_drain(cx)).await?;
                Arc::try_unwrap(file.file).or_else(|shared| shared.try_clone())?
            }
        };
        Ok((file, self.path, self.in_flight))
    }
}

/// The largest single write a [`GatedFile`] buffers.
const MAX_GATED_WRITE: usize = 2 * 1024 * 1024;

/// A received snapshot body whose every write runs under the member's
/// [`ReceiveGate`](super::halt::ReceiveGate) (#4497).
///
/// openraft writes the chunks of an inbound snapshot from the RPC task, outside
/// the engine lifecycle lock, and `tokio::fs::File` acknowledges a write before
/// its detached blocking operation has run. So neither the lifecycle lock nor
/// the handle can tell a retirement that the last write is over. Here the
/// blocking operation itself holds the gate: closing the gate waits for a
/// started write, and one that starts later is refused.
///
/// Like the tokio file, a write is acknowledged once it is handed to the
/// blocking pool; its error surfaces on the next operation.
struct GatedFile {
    file: Arc<std::fs::File>,
    gate: Arc<super::halt::ReceiveGate>,
    pending: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl GatedFile {
    /// Resolves once the outstanding write, if any, is over.
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let Some(pending) = self.pending.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let done = std::task::ready!(Pin::new(pending).poll(cx));
        self.pending = None;
        Poll::Ready(done.map_err(std::io::Error::other).flatten())
    }

    fn poll_write(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        std::task::ready!(self.poll_drain(cx))?;
        let chunk = buf.get(..MAX_GATED_WRITE).unwrap_or(buf).to_vec();
        let len = chunk.len();
        let (file, gate) = (Arc::clone(&self.file), Arc::clone(&self.gate));
        self.pending = Some(tokio::task::spawn_blocking(move || {
            gate.write(|| (&*file).write_all(&chunk))
        }));
        Poll::Ready(Ok(len))
    }
}

/// The on-disk identity of an open file, read from the HANDLE (never from a
/// pathname lookup): `(dev, ino)` on Unix, `(volume serial, file index)` on
/// Windows (volume serial + 128-bit `FILE_ID_INFO`). Used to prove a path still names
/// the file a handle was opened on (#3925 review, #4059). There is no
/// size/mtime fallback: a same-size replacement written within one timestamp
/// tick would be indistinguishable, so an unreadable ID fails closed. A target
/// that is neither Unix nor Windows has no implementation and does not compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileIdentity {
    device: u64,
    file: u128,
}

impl FileIdentity {
    /// The identity of the file `handle` is open on.
    #[cfg(unix)]
    pub(super) fn of(handle: &std::fs::File) -> std::io::Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let meta = handle.metadata()?;
        Ok(Self {
            device: meta.dev(),
            file: u128::from(meta.ino()),
        })
    }

    /// The identity of the file `handle` is open on: the volume serial plus
    /// the full 128-bit `FILE_ID_INFO` id (`GetFileInformationByHandleEx`).
    /// The legacy 64-bit index of `GetFileInformationByHandle` is not unique
    /// on ReFS, so it is never used; a failed query fails the check closed.
    #[cfg(windows)]
    pub(super) fn of(handle: &std::fs::File) -> std::io::Result<Self> {
        use std::os::windows::io::AsRawHandle;

        use windows_sys::Win32::Storage::FileSystem::{
            FILE_ID_INFO, FileIdInfo, GetFileInformationByHandleEx,
        };
        let mut info = FILE_ID_INFO::default();
        let size =
            u32::try_from(std::mem::size_of::<FILE_ID_INFO>()).map_err(std::io::Error::other)?;
        // SAFETY: the handle is open for the duration of the call (borrowed
        // from `handle`) and `info` is a valid out-buffer of `size` bytes.
        let ok = unsafe {
            GetFileInformationByHandleEx(
                handle.as_raw_handle(),
                FileIdInfo,
                std::ptr::from_mut(&mut info).cast(),
                size,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::other(format!(
                "file identity unproven: FILE_ID_INFO unavailable ({})",
                std::io::Error::last_os_error()
            )));
        }
        Ok(Self {
            device: info.VolumeSerialNumber,
            file: u128::from_le_bytes(info.FileId.Identifier),
        })
    }
}

/// Opens `path` itself — never following a final reparse point — so its
/// identity can be read from a handle (Windows has no `lstat` identity).
#[cfg(windows)]
fn open_no_follow(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;

    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE,
        FILE_SHARE_READ, FILE_SHARE_WRITE,
    };
    std::fs::OpenOptions::new()
        .access_mode(0)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}

/// The identity of the regular file `path` names (not following a symlink),
/// or an error when it is missing, not a regular file or unreadable.
#[cfg(unix)]
fn identity_at_path(path: &Path) -> std::io::Result<Option<FileIdentity>> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::symlink_metadata(path)?;
    Ok(meta.file_type().is_file().then(|| FileIdentity {
        device: meta.dev(),
        file: u128::from(meta.ino()),
    }))
}

#[cfg(windows)]
fn identity_at_path(path: &Path) -> std::io::Result<Option<FileIdentity>> {
    let at_path = open_no_follow(path)?;
    if !at_path.metadata()?.file_type().is_file() {
        return Ok(None);
    }
    FileIdentity::of(&at_path).map(Some)
}

/// Refuses (fails closed) unless `path` — not following a symlink — names
/// the same regular file as `handle`. A missing path, or one whose identity
/// cannot be read, is a mismatch too.
pub(super) fn ensure_path_names_handle(path: &Path, handle: FileIdentity) -> std::io::Result<()> {
    if identity_at_path(path)? != Some(handle) {
        return Err(std::io::Error::other(format!(
            "refusing to promote {path:?}: the path no longer names the snapshot file that was read"
        )));
    }
    Ok(())
}

impl tokio::io::AsyncRead for SnapshotFile {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().body {
            SnapshotBody::Serving(file) => Pin::new(file).poll_read(cx, buf),
            // The install reads the body back through `into_parts`.
            SnapshotBody::Receiving(_) => Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "a snapshot being received is write-only",
            ))),
        }
    }
}

impl tokio::io::AsyncWrite for SnapshotFile {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match &mut self.get_mut().body {
            SnapshotBody::Serving(file) => Pin::new(file).poll_write(cx, buf),
            SnapshotBody::Receiving(file) => file.poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().body {
            SnapshotBody::Serving(file) => Pin::new(file).poll_flush(cx),
            SnapshotBody::Receiving(file) => file.poll_drain(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut self.get_mut().body {
            SnapshotBody::Serving(file) => Pin::new(file).poll_shutdown(cx),
            SnapshotBody::Receiving(file) => file.poll_drain(cx),
        }
    }
}

impl tokio::io::AsyncSeek for SnapshotFile {
    fn start_seek(self: Pin<&mut Self>, position: std::io::SeekFrom) -> std::io::Result<()> {
        use std::io::Seek as _;
        match &mut self.get_mut().body {
            SnapshotBody::Serving(file) => Pin::new(file).start_seek(position),
            // As for the tokio file: the caller drains with `poll_complete`
            // first, so a seek can never move an outstanding write.
            SnapshotBody::Receiving(file) if file.pending.is_some() => Err(std::io::Error::other(
                "a write is outstanding; call poll_complete before start_seek",
            )),
            SnapshotBody::Receiving(file) => (&*file.file).seek(position).map(drop),
        }
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        use std::io::Seek as _;
        match &mut self.get_mut().body {
            SnapshotBody::Serving(file) => Pin::new(file).poll_complete(cx),
            SnapshotBody::Receiving(file) => {
                std::task::ready!(file.poll_drain(cx))?;
                Poll::Ready((&*file.file).stream_position())
            }
        }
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
    meta: SnapshotMeta<NodeId, BasicNode>,
    path: PathBuf,
}

impl StoredSnapshot {
    /// Pairs a published snapshot's metadata with its on-disk body.
    pub(crate) fn new(meta: SnapshotMeta<NodeId, BasicNode>, path: PathBuf) -> Self {
        Self { meta, path }
    }

    /// The snapshot's metadata (read-only: the published pointer never
    /// changes behind the publication lock).
    pub(crate) fn meta(&self) -> &SnapshotMeta<NodeId, BasicNode> {
        &self.meta
    }

    /// The snapshot body's path on disk.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Splits into `(meta, path)` by value.
    pub(crate) fn into_parts(self) -> (SnapshotMeta<NodeId, BasicNode>, PathBuf) {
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
    file: String,
    last_log_id: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    snapshot_id: String,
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
        f.sync_all()?;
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
/// The crate's one directory barrier: the Raft log store uses it too (a plain
/// `File::open` of a directory fails on Windows).
///
/// Unix: `fsync` on a directory handle. Windows (#4059): `FlushFileBuffers`
/// on a writable directory handle opened with `FILE_FLAG_BACKUP_SEMANTICS`,
/// which flushes the directory's metadata. A successful flush only proves
/// directory persistence on NTFS (MS-FSA Appendix A), so the filesystem is
/// checked through the opened handle and any other filesystem (ReFS, FAT,
/// exFAT, network shares, ...) is refused with an error: the log is never
/// purged on an unproven publication. Supported: Unix filesystems honouring
/// directory `fsync`, and NTFS on Windows. Never a silent no-op.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    if sync_fault::armed(dir) {
        return Err(std::io::Error::other(format!(
            "injected directory sync failure for {dir:?}"
        )));
    }
    let handle = open_dir_for_sync(dir)?;
    #[cfg(windows)]
    ensure_directory_persisting_fs(&handle, dir)?;
    handle.sync_all()
}

/// The filesystem name (e.g. `NTFS`) of the volume `handle` is open on.
#[cfg(windows)]
fn filesystem_name(handle: &std::fs::File) -> std::io::Result<String> {
    use std::os::windows::io::AsRawHandle;

    use windows_sys::Win32::Storage::FileSystem::GetVolumeInformationByHandleW;
    let mut fs_name = [0u16; 64];
    let len = u32::try_from(fs_name.len()).map_err(std::io::Error::other)?;
    // SAFETY: the handle is open for the call; `fs_name` is a valid buffer of
    // `len` UTF-16 units and every other out-pointer is null (not requested).
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            handle.as_raw_handle(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            fs_name.as_mut_ptr(),
            len,
        )
    };
    if ok == 0 {
        return Err(std::io::Error::last_os_error());
    }
    let end = fs_name
        .iter()
        .position(|&c| c == 0)
        .unwrap_or(fs_name.len());
    Ok(String::from_utf16_lossy(fs_name.get(..end).unwrap_or(&[])))
}

/// Refuses a directory on a filesystem not known to persist directory
/// entries on `FlushFileBuffers` (only NTFS is).
#[cfg(windows)]
fn ensure_directory_persisting_fs(handle: &std::fs::File, dir: &Path) -> std::io::Result<()> {
    let fs = filesystem_name(handle).map_err(|e| {
        std::io::Error::other(format!(
            "directory sync of {dir:?} unproven: cannot read its filesystem ({e})"
        ))
    })?;
    if !fs.eq_ignore_ascii_case("NTFS") {
        return Err(std::io::Error::other(format!(
            "directory sync of {dir:?} unproven: filesystem {fs:?} is not known to persist \
             directory entries (only NTFS is supported on Windows)"
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn open_dir_for_sync(dir: &Path) -> std::io::Result<std::fs::File> {
    std::fs::File::open(dir)
}

#[cfg(windows)]
fn open_dir_for_sync(dir: &Path) -> std::io::Result<std::fs::File> {
    use std::os::windows::fs::OpenOptionsExt;

    use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS;
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)
}

/// Test-only fault injection for [`sync_dir`] (#4059): a sync of an armed
/// directory fails, so tests can prove a failed barrier never reports a
/// successful publication.
#[cfg(test)]
pub(super) mod sync_fault {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    static ARMED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    /// Fails every [`super::sync_dir`] of `dir` until the guard drops.
    pub(in crate::raft) fn arm(dir: &Path) -> Guard {
        ARMED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(dir.to_path_buf());
        Guard(dir.to_path_buf())
    }

    pub(super) fn armed(dir: &Path) -> bool {
        ARMED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|d| d == dir)
    }

    pub(in crate::raft) struct Guard(PathBuf);

    impl Drop for Guard {
        fn drop(&mut self) {
            ARMED
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|d| d != &self.0);
        }
    }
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
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(marker)?
            .sync_all()?;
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
        snapshot_id: stored.meta.snapshot_id.clone(),
    };
    let bytes = serde_json::to_vec(&ptr)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp = dir.join(format!("current-snapshot.json.tmp-{}", std::process::id()));
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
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
pub(crate) fn publish_test_snapshot(dir: &Path, last_log_id: LogId<NodeId>) {
    let path = dir.join(format!("snap-{}.bin", last_log_id.index));
    std::fs::write(&path, b"x").expect("write snapshot body");
    let meta = SnapshotMeta {
        last_log_id: Some(last_log_id),
        last_membership: StoredMembership::default(),
        snapshot_id: format!("test-snap-{}", last_log_id.index),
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
            snapshot_id: ptr.snapshot_id,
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
pub(crate) fn published_snapshot_log_id(snapshot_dir: &Path) -> Option<LogId<NodeId>> {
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
pub fn durable_log_tip(log_dir: &Path) -> std::io::Result<Option<LogId<NodeId>>> {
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
/// `me` from there on. A learner's or a joint membership proves nothing.
pub fn durable_sole_voter(log_dir: &Path, me: NodeId) -> std::io::Result<bool> {
    if !log_dir.try_exists()? {
        return Ok(false);
    }
    let sole = |m: &openraft::Membership<NodeId, BasicNode>| {
        let configs = m.get_joint_config();
        configs.len() == 1 && configs.iter().all(|c| c.len() == 1 && c.contains(&me))
    };
    // The log keeps entries the snapshot already covers, never older
    // membership than the snapshot's unless they were installed over.
    let log = crate::raft_logstore::RaftLogStore::open(log_dir)?.last_membership()?;
    let snapshot = read_snapshot_ptr(&snapshot_dir_of(log_dir)).map(|s| s.meta.last_membership);
    Ok(match (log, snapshot) {
        (Some((id, m)), Some(s)) if Some(id) >= *s.log_id() => sole(&m),
        (_, Some(s)) => sole(s.membership()),
        (Some((_, m)), None) => sole(&m),
        (None, None) => false,
    })
}

/// The replication state journaled in each [`Event::RaftEntryApplied`] record
/// (#1405): the applied log id and the membership in effect after it. Opaque to
/// engine-core (carried as a JSON string), decoded only here.
///
/// `digest` (ADR 0066 slice 5, #1664) is this replica's chain digest AFTER the
/// entry. Additive on the wire: a pre-#1664 record decodes with `None` (the
/// chain re-bases at the next entry), and a pre-#1664 reader ignores it.
#[derive(Serialize, Deserialize)]
pub(super) struct JournaledRaftState {
    log_id: LogId<NodeId>,
    membership: StoredMembership<NodeId, BasicNode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<EntryDigest>,
}

impl JournaledRaftState {
    /// The last applied entry this record seeds.
    pub(crate) fn log_id(&self) -> LogId<NodeId> {
        self.log_id
    }

    /// The membership as of that entry, by value.
    pub(crate) fn into_membership(self) -> StoredMembership<NodeId, BasicNode> {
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
    log_id: LogId<NodeId>,
    membership: &StoredMembership<NodeId, BasicNode>,
    digest: Option<EntryDigest>,
) -> std::io::Result<String> {
    serde_json::to_string(&JournaledRaftState {
        log_id,
        membership: membership.clone(),
        digest,
    })
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}
