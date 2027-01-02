//! Streaming/sidecar snapshot capture and restore (#1337).
//!
//! # The defect this fixes
//!
//! A *self-contained* classic snapshot must carry every instance's variables —
//! including the instances that were spilled off-heap precisely because the live
//! working set exceeds available RAM. The pre-#1337 capture
//! ([`Journal::engine_snapshot`](crate::journal::Journal)) folded **every** cold
//! instance and **every** spilled variable map back into a single in-memory
//! [`nanobpmn_engine_core::EngineSnapshot`] before serializing it, so a periodic
//! or Raft snapshot transiently recreated the entire working set on the engine
//! heap at once — a long actor stall, or OOM, on exactly the memory-constrained
//! nodes spill targets.
//!
//! # The shape of the fix
//!
//! A snapshot is still self-contained and still restores every variable — but it
//! is **assembled as a stream, not materialized as one value**:
//!
//! - The **control** half (every [`State`](nanobpmn_engine_core::State) map
//!   except the per-instance payloads, plus the scalar generator/clock metadata)
//!   is small and is serialized directly.
//! - Each **instance** (its control state, jobs, timers, subscriptions and
//!   variables) becomes one self-contained
//!   [`InstanceSnapshot`](nanobpmn_engine_core::InstanceSnapshot). Resident
//!   instances are lifted out of the cloned state one at a time; **cold**
//!   instances are read row-by-row from the spill store and *never become
//!   resident*; a variable-spilled instance's payload is resolved from the spill
//!   tier as it is streamed. Each is appended to the current **chunk** and the
//!   chunk is flushed (and dropped) once it reaches a size bound — so the peak
//!   heap is bounded by one chunk, never by the whole cold set.
//!
//! Restore is the mirror: read the control half, then stream the instance chunks
//! back, restoring one instance at a time.
//!
//! # On-disk layout
//!
//! The sidecar is a single file of newline-delimited JSON **frames**:
//!
//! ```text
//! {"format_version":3,"incarnation":…,"engine_fingerprint":"…"}\n   (header)
//! {"covered_events":…,"control":{…}}\n                              (control frame)
//!   — or, once the stage latch is set (#2404), the same frame keyed
//!   `"latched_control"` instead of `"control"`, so pre-#2404 readers refuse it
//! {"instances":[<InstanceSnapshot>, …]}\n                           (chunk frame, ×N)
//! {"instances":[],"end":true}\n                                     (terminal frame)
//! ```
//!
//! Each frame is one compact JSON line, so a reader streams it line-by-line with
//! a `BufReader` and never holds more than one chunk in memory. The header is
//! the same always-parseable envelope [`crate::seglog`] stamps on a snapshot, so
//! a reader can learn the `format_version` before attempting the body.

use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::sync::Arc;

use nanobpmn_engine_core::{EngineSnapshot, InstanceSnapshot, Key};

use crate::durable_fs::{FileIdentity, ensure_path_names_handle};
use crate::varspill::VarSpillStore;
use crate::varstore::VarStore;

/// The instance-chunk size bound: a chunk frame is flushed once it holds this
/// many instances. This bounds the number of instance payloads resident at once
/// during both capture and restore to a small constant, independent of how large
/// the cold/spilled working set is. (A *byte* bound would be tighter still, but
/// the instance count is what the capture loop naturally controls, and the
/// per-instance payload is what spill already bounds.)
pub const STREAM_CHUNK_INSTANCES: usize = 64;

/// One streamed instance chunk: a bounded batch of self-contained instance
/// payloads. `end` marks the terminal frame, so a reader can distinguish "clean
/// end of stream" from a truncated file (a torn write must fail closed, not
/// silently restore a prefix of the instances).
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct InstanceChunk {
    instances: Vec<InstanceSnapshot>,
    #[serde(default)]
    end: bool,
}

/// Declares [`ControlFrame`]'s legacy `control` key aliases ONCE (#4158): the
/// one list generates both the serde aliases and [`KNOWN_CONTROL_FRAME_KEYS`],
/// so a supported alias can never be missing from the downgrade classifier.
macro_rules! control_frame_with_aliases {
    ($($alias:literal),+ $(,)?) => {
        /// The control frame: everything in the snapshot **except** the per-instance
        /// payloads, plus the absolute event count the snapshot covers. `control` is the
        /// full [`EngineSnapshot`] with `state.instances` emptied (and the per-instance
        /// jobs/timers/subscriptions/incidents lifted out into the instance chunks).
        #[derive(serde::Serialize, serde::Deserialize)]
        pub(crate) struct ControlFrame {
            covered_events: u64,
            /// Written under the key [`control_frame_key`] derives from the state's
            /// one-way latches (#2404, #2660), see [`KeyedControlFrame`].
            #[serde($(alias = $alias),+)]
            control: EngineSnapshot,
            /// The rebase-floor identity this snapshot was stamped with (#1405), see
            /// `seglog::PersistedSnapshot::base_id`. Additive: absent decodes as `None`.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            base_id: Option<u64>,
        }

        /// Every key a [`ControlFrame`] is read from: the canonical `control`
        /// and each of its serde aliases, generated from the same list.
        const KNOWN_CONTROL_FRAME_KEYS: &[&str] = &["control", $($alias),+];
    };
}

control_frame_with_aliases!(
    "latched_control",
    "fanout_control",
    "policy_control",
    "revision_control",
    "script_tools_control",
    "teardown_control",
    "enforcement_control",
    "boundary_listeners_control",
    "config_distribution_control",
    "scope_teardown_stages_control",
    "signal_output_staging_control",
    "adhoc_container_outputs_control",
    "capability_activation_control",
);

/// The control frame as WRITTEN (#2404, #2660). Identical to
/// [`ControlFrame`] except that the engine skeleton is keyed by
/// [`control_frame_key`]: `control` before any latch, `latched_control` once
/// the `start-dispatch-ack-v1` latch is recorded, `fanout_control` once a
/// fan-out continuation ever was, `policy_control` once the authorization
/// enforcement policy was ever applied or staged (#2827), `revision_control`
/// once the state depends on identity revisions (#2803), `script_tools_control`
/// once a script-task ad-hoc tool definition ever was (#2906),
/// `teardown_control` once a forced teardown continuation ever was (#3558,
/// whose `forced` flag a pre-#3049 reader would drop), `enforcement_control`
/// once the enforcement policy ever was (#3455, which supersedes
/// `policy_control`: no longer written, still read),
/// `boundary_listeners_control` once the boundary `canceling`-listener latch
/// is recorded (#3464), `config_distribution_control` once a revisioned
/// configuration write ever applied (#3606), `scope_teardown_stages_control`
/// once a scope teardown was staged (#3698), `signal_output_staging_control`
/// once a signal recipient output was staged (#3611, #4052),
/// `adhoc_container_outputs_control` once the ad-hoc container outputs latch
/// is recorded (#4222), `capability_activation_control` once any capability
/// is activated through the generic latch (#4237). A reader
/// predating a latch requires one of
/// the keys it knows, so it REFUSES a post-latch snapshot (missing field)
/// instead of silently dropping the latched state (pending dispatches and
/// dedup pins for #2404, `pending_fanouts` for #2660). This is the rollback
/// and mixed-version fence for the Raft snapshot path, whose readers
/// (`restore_from_current_snapshot`, `install_snapshot_inner`) released
/// before #4158 skip the envelope header without checking its version. Since
/// #4158 the streaming reader checks the header version first and reports an
/// unknown control key as possibly newer-release data; the seglog path is
/// fenced by the header version as well.
struct KeyedControlFrame<'a> {
    covered_events: u64,
    control: &'a EngineSnapshot,
    base_id: Option<u64>,
}

impl serde::Serialize for KeyedControlFrame<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("covered_events", &self.covered_events)?;
        map.serialize_entry(control_frame_key(&self.control.state), self.control)?;
        if let Some(base_id) = self.base_id {
            map.serialize_entry("base_id", &base_id)?;
        }
        map.end()
    }
}

/// The control-frame key a snapshot of `state` is written under (#2404,
/// #2660): the single mapping from the snapshot format the state requires
/// ([`nanobpmn_engine_core::State::snapshot_format_version`]), so the frame
/// fence cannot drift from the header version.
fn control_frame_key(state: &nanobpmn_engine_core::State) -> &'static str {
    let version = state.snapshot_format_version();
    if version >= nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION {
        "capability_activation_control"
    } else if version >= nanobpmn_engine_core::PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION {
        "adhoc_container_outputs_control"
    } else if version >= nanobpmn_engine_core::PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION {
        "signal_output_staging_control"
    } else if version >= nanobpmn_engine_core::PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION {
        "scope_teardown_stages_control"
    } else if version >= nanobpmn_engine_core::PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION {
        "config_distribution_control"
    } else if version >= nanobpmn_engine_core::PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION {
        "boundary_listeners_control"
    } else if version
        >= nanobpmn_engine_core::PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION
    {
        "enforcement_control"
    } else if version >= nanobpmn_engine_core::PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION {
        "teardown_control"
    } else if version >= nanobpmn_engine_core::PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION {
        "script_tools_control"
    } else if version >= nanobpmn_engine_core::PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION {
        "revision_control"
    } else if version >= nanobpmn_engine_core::PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION {
        "policy_control"
    } else if version >= nanobpmn_engine_core::PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION {
        "fanout_control"
    } else if version >= nanobpmn_engine_core::PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION {
        "latched_control"
    } else {
        "control"
    }
}

/// A streaming capture: the engine state read on the engine thread (a
/// consistent read of the live state), consumed off it (the streaming
/// serialize). Splitting the two lets the Raft snapshot builder capture on the
/// state-machine worker and stream to disk from a blocking task, so the engine
/// actor never performs the (potentially long) serialize.
///
/// A capture taken on the engine actor is **deferred** (#3218): it holds the
/// whole cloned [`EngineSnapshot`], and the O(live state) decomposition into a
/// control skeleton plus one self-contained payload per resident instance
/// ([`Engine::decompose_state_for_streaming`](nanobpmn_engine_core::Engine::decompose_state_for_streaming))
/// runs only in [`into_parts`](StreamingCapture::into_parts), on the off-actor
/// writer. Neither form contains the cold set — cold instances are read from
/// the spill store as they stream out.
pub struct StreamingCapture {
    inner: CaptureForm,
}

enum CaptureForm {
    /// Already split: `control` is the engine state with `instances` emptied;
    /// `resident` holds the resident instances' self-contained payloads.
    Split {
        control: EngineSnapshot,
        resident: Vec<InstanceSnapshot>,
    },
    /// The whole captured snapshot, not yet decomposed.
    Deferred(EngineSnapshot),
}

impl StreamingCapture {
    /// A capture already split into its control skeleton and resident payloads.
    pub fn split(control: EngineSnapshot, resident: Vec<InstanceSnapshot>) -> Self {
        Self {
            inner: CaptureForm::Split { control, resident },
        }
    }

    /// A capture of the whole snapshot whose decomposition is deferred to
    /// [`into_parts`](StreamingCapture::into_parts) — the form the engine actor
    /// produces, so the decomposition never runs on the actor (#3218).
    pub fn deferred(full: EngineSnapshot) -> Self {
        Self {
            inner: CaptureForm::Deferred(full),
        }
    }

    /// Whether the decomposition is still pending (it has not run yet).
    pub fn is_deferred(&self) -> bool {
        matches!(self.inner, CaptureForm::Deferred(_))
    }

    /// The captured engine state's control-level fields (latches, identity,
    /// definitions). Decomposition only moves instance-owned entities out, so
    /// every control-level query (e.g. `snapshot_format_version`) answers the
    /// same on either form.
    pub fn state(&self) -> &nanobpmn_engine_core::State {
        match &self.inner {
            CaptureForm::Split { control, .. } => &control.state,
            CaptureForm::Deferred(full) => &full.state,
        }
    }

    /// The control skeleton and the resident per-instance payloads, decomposing
    /// a deferred capture now. Call it off the engine actor.
    pub fn into_parts(self) -> (EngineSnapshot, Vec<InstanceSnapshot>) {
        match self.inner {
            CaptureForm::Split { control, resident } => (control, resident),
            CaptureForm::Deferred(full) => {
                let (state, resident) =
                    nanobpmn_engine_core::Engine::decompose_state_for_streaming(full.state);
                (
                    EngineSnapshot {
                        state,
                        partition_id: full.partition_id,
                        next_local: full.next_local,
                        num_partitions: full.num_partitions,
                        now: full.now,
                        start_dispatch_rr: full.start_dispatch_rr,
                        raft_applied: full.raft_applied,
                    },
                    resident,
                )
            }
        }
    }

    /// Reassembles a full, self-contained [`EngineSnapshot`] from the control
    /// half plus every instance payload (resident and cold alike). Used on the
    /// *restore* side, where the whole working set is about to become resident
    /// anyway (a snapshot install / boot rebuilds the engine in memory).
    pub fn reassemble(self, cold: Vec<InstanceSnapshot>) -> EngineSnapshot {
        let (mut control, resident) = match self.inner {
            CaptureForm::Split { control, resident } => (control, resident),
            CaptureForm::Deferred(full) => (full, Vec::new()),
        };
        for snap in resident.into_iter().chain(cold) {
            nanobpmn_engine_core::restore_instance_snapshot(&mut control.state, snap);
        }
        control
    }
}

/// The parameters of a streaming snapshot write, bundled to keep
/// [`write_streaming_snapshot`]'s arity readable. See that function's docs for
/// the semantics of each field.
pub struct StreamWrite<'a, I, RC, RS>
where
    I: IntoIterator<Item = InstanceSnapshot>,
    RC: FnMut(Key) -> std::io::Result<InstanceSnapshot>,
    RS: FnMut(&mut InstanceSnapshot) -> std::io::Result<()>,
{
    pub path: &'a Path,
    pub header_line: &'a str,
    pub covered_events: u64,
    /// The rebase-floor identity to stamp into the control frame (#1405).
    pub base_id: Option<u64>,
    pub control: EngineSnapshot,
    pub instances: I,
    pub cold: &'a [Key],
    pub read_cold: RC,
    pub resolve_spilled: RS,
    /// When true, a variable-spilled instance is serialized **as-is** (empty
    /// placeholder + the spilled flag), never resolved through `resolve_spilled`.
    /// This is the lean-snapshot mode (#1463 review): the authoritative durable
    /// var store holds the payload in lockstep, so the snapshot is control-only
    /// by design and resolving the placeholder would both fail (no spill store
    /// is wired for it) and be wrong (the snapshot must stay variable-free).
    /// When false (the self-contained default), every spilled flag is resolved
    /// so the snapshot restores every variable with no dependency on any store.
    pub control_only: bool,
}

/// The last check before a complete, staged snapshot replaces the recovery base
/// (#4520): an error drops the staged file and leaves the base as it was. Writing
/// takes long, so what was checked before it may no longer hold.
pub type Admit<'a> = &'a mut dyn FnMut() -> std::io::Result<()>;

/// Streams a self-contained snapshot to `path` without ever holding the whole
/// cold set in memory.
///
/// * `header_line` is the always-parseable envelope header (already serialized,
///   no trailing newline) — the caller stamps the format version into it.
/// * `covered_events` is the absolute journal-event count the snapshot subsumes.
/// * `control` is the snapshot skeleton (instances already emptied).
/// * `instances` yields the decomposed per-instance payloads **for the resident
///   set** (consumed one at a time, dropped after their chunk flushes).
/// * `cold` is the list of wholly off-heap instance keys, each resolved lazily
///   from the spill store via `read_cold` as it is streamed, so a cold instance
///   never becomes resident.
/// * `resolve_spilled` fills a variable-spilled instance's payload in place from
///   the spill tier just before it is serialized.
///
/// Fail-closed: any I/O error, any cold row that will not read, or any spilled
/// payload that cannot be resolved aborts the write (returns `Err`) and removes
/// the partial file, so an incomplete snapshot is never sealed — the caller must
/// treat `Err` exactly like the existing fail-closed capture returning `None`.
///
/// The two closures are injected so this module stays free of the journal's
/// spill-store wiring (and unit-testable without one).
///
/// The parameters are bundled into [`StreamWrite`] to keep the arity readable.
pub fn write_streaming_snapshot<I, RC, RS>(req: StreamWrite<'_, I, RC, RS>) -> std::io::Result<()>
where
    I: IntoIterator<Item = InstanceSnapshot>,
    RC: FnMut(Key) -> std::io::Result<InstanceSnapshot>,
    RS: FnMut(&mut InstanceSnapshot) -> std::io::Result<()>,
{
    write_streaming_snapshot_retaining(req).map(drop)
}

/// [`write_streaming_snapshot`], returning the writable handle the body was
/// fsynced through, still open on the promoted file (#3927 review). A caller
/// that must prove a later path lookup names exactly the bytes it wrote takes
/// the file identity from this handle (not from a racy pathname lookup) and
/// retains it through publication.
pub fn write_streaming_snapshot_retaining<I, RC, RS>(
    req: StreamWrite<'_, I, RC, RS>,
) -> std::io::Result<File>
where
    I: IntoIterator<Item = InstanceSnapshot>,
    RC: FnMut(Key) -> std::io::Result<InstanceSnapshot>,
    RS: FnMut(&mut InstanceSnapshot) -> std::io::Result<()>,
{
    write_streaming_snapshot_admitted(req, &mut || Ok(()))
}

/// [`write_streaming_snapshot_retaining`], promoted only if `admit` agrees.
fn write_streaming_snapshot_admitted<I, RC, RS>(
    req: StreamWrite<'_, I, RC, RS>,
    admit: Admit<'_>,
) -> std::io::Result<File>
where
    I: IntoIterator<Item = InstanceSnapshot>,
    RC: FnMut(Key) -> std::io::Result<InstanceSnapshot>,
    RS: FnMut(&mut InstanceSnapshot) -> std::io::Result<()>,
{
    let StreamWrite {
        path,
        header_line,
        covered_events,
        base_id,
        control,
        instances,
        cold,
        mut read_cold,
        mut resolve_spilled,
        control_only,
    } = req;
    let (staging, file) = Staging::create(&path.with_extension("tmp"))?;
    let outcome = write_streaming_snapshot_inner(
        file,
        header_line,
        covered_events,
        base_id,
        control,
        instances,
        cold,
        &mut read_cold,
        &mut resolve_spilled,
        control_only,
    );
    match outcome {
        Ok(f) => promote_snapshot_with(f, &staging, path, admit, sync_rename_dir),
        Err(e) => {
            // Never leave a partial snapshot behind to be mistaken for a complete
            // one on recovery.
            staging.discard();
            Err(e)
        }
    }
}

/// A staging file whose identity was read BEFORE any body was written to it
/// (#4610): a file system that cannot give one fails with an empty file, never
/// with a full serialized body that cannot be proven ours to delete.
struct Staging {
    path: std::path::PathBuf,
    identity: FileIdentity,
}

impl Staging {
    fn create(path: &Path) -> std::io::Result<(Self, File)> {
        Self::create_with(path, FileIdentity::of)
    }

    /// [`create`](Self::create) with an injectable identity query (for tests).
    fn create_with(
        path: &Path,
        identify: impl FnOnce(&File) -> std::io::Result<FileIdentity>,
    ) -> std::io::Result<(Self, File)> {
        let file = File::create(path)?;
        match identify(&file) {
            Ok(identity) => {
                let path = path.to_path_buf();
                Ok((Self { path, identity }, file))
            }
            Err(e) => {
                drop(file);
                let _ = std::fs::remove_file(path);
                Err(e)
            }
        }
    }

    /// Removes the staging file, unless its path was swapped for another file.
    fn discard(&self) {
        if ensure_path_names_handle(&self.path, self.identity).is_ok() {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Atomically promote a fully-written staging file `tmp` to `path` — the ONE
/// promotion path for every streaming snapshot writer (#3925 review): fsync the
/// content through a WRITABLE handle (Windows' FlushFileBuffers rejects a
/// read-only one), rename, then fsync the containing directory so the rename
/// itself is durable. Every failure propagates, so a caller never compacts or
/// publishes a pointer to a body whose directory entry may not survive a crash.
///
/// `admit` ([`Admit`]) runs once the content is durable, right before anything
/// at `path` changes. `dir_barrier` is [`sync_rename_dir`], or a test's.
///
/// A barrier failure AFTER the rename always KEEPS the fsynced file at `path`
/// — whether it replaced an older checkpoint or landed at a previously unused
/// name (#3925 review). A caller such as a journal rebase may already have
/// published a recovery floor (`checkpoint_base`) that only this snapshot
/// satisfies, so deleting it could leave a normal restart with no usable
/// checkpoint. The content is complete and fsynced; only the directory entry's
/// durability is uncertain: after a crash `path` may hold either the
/// pre-rename state or this replacement, so recovery must not assume a
/// rollback. The error still propagates, so the caller skips compaction and
/// pointer publication. Recovery syncs the directory before it uses the file, and
/// falls back to the preserved one when the file is unusable; the single-journal
/// writer adds no further checkpoint until a barrier succeeds (#4610).
///
/// A previous checkpoint at `path` is first preserved beside it (#4065, see
/// [`preserve_previous_checkpoint`]), so at every step at least one checkpoint
/// is durable. A barrier failure while preserving it aborts BEFORE the rename:
/// `path` keeps the previous checkpoint, as for a failed content fsync.
///
/// `f` is the writer's OWN serialization handle (#3927 review), never a reopen
/// of the staging path: the content is fsynced through it, and the promotion refuses
/// (removing nothing it did not write) if the staging path no longer names
/// that handle's file, so a staging path swapped after serialization can never
/// be renamed into place as if it were the writer's output.
fn promote_snapshot_with(
    f: File,
    staging: &Staging,
    path: &Path,
    admit: Admit<'_>,
    mut dir_barrier: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<File> {
    let Staging {
        path: tmp,
        identity,
    } = staging;
    let identity = *identity;
    let staged = (|| {
        crate::seglog::sync_file(&f)?;
        admit()?;
        ensure_path_names_handle(tmp, identity)?;
        let prev = preserve_previous_checkpoint(path, &mut dir_barrier)?;
        std::fs::rename(tmp, path)?;
        Ok(prev)
    })();
    let prev = match staged {
        Ok(prev) => prev,
        Err(e) => {
            // The body never reached `path`: drop it, or repeated failures under
            // advancing names would fill the disk (#4610).
            staging.discard();
            return Err(e);
        }
    };
    // Re-check after the rename: a swap between the check and the rename must
    // not be published as the writer's output either.
    ensure_path_names_handle(path, identity)?;
    dir_barrier(path)?;
    // The replacement's directory entry is durable: the preserved copy is no
    // longer the only usable checkpoint. A failed reap is harmless (the next
    // promotion replaces it), so it never fails the promotion.
    if let Some(prev) = prev {
        let _ = std::fs::remove_file(prev);
    }
    Ok(f)
}

/// The post-rename directory barrier: fsync the directory holding `path`.
pub(crate) fn sync_rename_dir(path: &Path) -> std::io::Result<()> {
    crate::seglog::fsync_dir(sync_dir_of(path))
}

/// The suffix of a preserved checkpoint's name.
const PREVIOUS_SUFFIX: &str = ".prev";

/// The side name a checkpoint at `path` is preserved under while a
/// replacement is promoted over it (#4065).
pub(crate) fn previous_checkpoint_path(path: &Path) -> std::path::PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(PREVIOUS_SUFFIX);
    std::path::PathBuf::from(name)
}

/// The inverse of [`previous_checkpoint_path`]: the name a preserved copy is
/// the previous version of, or `None` when `name` is not one.
pub(crate) fn strip_previous_suffix(name: &str) -> Option<&str> {
    name.strip_suffix(PREVIOUS_SUFFIX)
}

/// The path `path` is a checkpoint for: `path` itself, or the original of a
/// preserved copy.
pub(crate) fn current_checkpoint_path(path: &Path) -> std::path::PathBuf {
    match path.file_name().and_then(|n| n.to_str()) {
        Some(name) => path.with_file_name(strip_previous_suffix(name).unwrap_or(name)),
        None => path.to_path_buf(),
    }
}

/// Before a rename replaces the checkpoint at `path` (the shared-journal
/// `msnapshot.bin` is overwritten in place), keep the existing body reachable
/// under [`previous_checkpoint_path`] (#4065): if the post-rename directory
/// barrier fails, the last checkpoint known to be durable is not lost.
///
/// The copy is a hard link where the file system has them: the rename swaps the
/// directory entry and leaves the old inode's bytes untouched, so the link
/// keeps them intact.
///
/// Two directory barriers keep a durable checkpoint at every step, and either
/// one failing aborts the promotion with `path` untouched:
/// - A `.prev` left by an earlier failed barrier may be the ONLY durable
///   checkpoint, so it is dropped only once the entry at `path` is durable.
/// - The new `.prev` entry is durable before the caller's rename replaces
///   `path`, so a crash after a failed post-rename barrier cannot lose it.
///
/// Returns the preserved path, or `None` when `path` did not exist.
fn preserve_previous_checkpoint(
    path: &Path,
    dir_barrier: &mut impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<Option<std::path::PathBuf>> {
    if !entry_exists(path)? {
        return Ok(None);
    }
    let prev = previous_checkpoint_path(path);
    if entry_exists(&prev)? {
        dir_barrier(path)?;
        std::fs::remove_file(&prev)?;
    }
    std::fs::hard_link(path, &prev).or_else(|_| copy_checkpoint(path, &prev))?;
    dir_barrier(path)?;
    Ok(Some(prev))
}

/// Whether `path` names a directory entry (not following a symlink). Any error
/// other than "not found" propagates, never reads as absence.
fn entry_exists(path: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// The fallback for a file system without hard links: an fsynced copy into a
/// file it creates. It never truncates an existing `to`, which could be a link
/// to `from`.
fn copy_checkpoint(from: &Path, to: &Path) -> std::io::Result<()> {
    let mut source = File::open(from)?;
    let mut target = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)?;
    std::io::copy(&mut source, &mut target)?;
    crate::durable_fs::sync_file(&target)
}

/// The directory whose entry a rename of `path` lands in. `Path::parent()`
/// yields `Some("")` for a bare filename (and `None` for a root), neither of
/// which `File::open` accepts, so both map to the current directory (#3925
/// review).
pub(crate) fn sync_dir_of(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

#[allow(clippy::too_many_arguments)]
fn write_streaming_snapshot_inner<I, RC, RS>(
    file: File,
    header_line: &str,
    covered_events: u64,
    base_id: Option<u64>,
    control: EngineSnapshot,
    instances: I,
    cold: &[Key],
    read_cold: &mut RC,
    resolve_spilled: &mut RS,
    control_only: bool,
) -> std::io::Result<File>
where
    I: IntoIterator<Item = InstanceSnapshot>,
    RC: FnMut(Key) -> std::io::Result<InstanceSnapshot>,
    RS: FnMut(&mut InstanceSnapshot) -> std::io::Result<()>,
{
    let mut w = BufWriter::new(file);

    // Header (always-parseable envelope line) then the control frame.
    w.write_all(header_line.as_bytes())?;
    w.write_all(b"\n")?;
    serde_json::to_writer(
        &mut w,
        &KeyedControlFrame {
            covered_events,
            control: &control,
            base_id,
        },
    )
    .map_err(into_invalid_data)?;
    w.write_all(b"\n")?;

    // Flush one chunk frame: serialize + newline, then drop the batch. At most
    // STREAM_CHUNK_INSTANCES payloads are live in the writer at once.
    fn flush_chunk(
        w: &mut BufWriter<File>,
        chunk: &mut Vec<InstanceSnapshot>,
        end: bool,
    ) -> std::io::Result<()> {
        if chunk.is_empty() && !end {
            return Ok(());
        }
        let frame = InstanceChunk {
            instances: std::mem::take(chunk),
            end,
        };
        serde_json::to_writer(&mut *w, &frame).map_err(into_invalid_data)?;
        w.write_all(b"\n")?;
        Ok(())
    }

    let mut chunk: Vec<InstanceSnapshot> = Vec::with_capacity(STREAM_CHUNK_INSTANCES);

    // Resident instances: resolve a spilled payload just before it serializes,
    // then stream it out — UNLESS control_only (lean mode), which serializes the
    // placeholder as-is. Consuming `instances` by value drops each payload as
    // its chunk flushes.
    for mut snap in instances {
        if snap.instance.variables_spilled && !control_only {
            resolve_spilled(&mut snap)?;
        }
        chunk.push(snap);
        if chunk.len() >= STREAM_CHUNK_INSTANCES {
            flush_chunk(&mut w, &mut chunk, false)?;
        }
    }

    // Cold instances: read one row straight from the spill store, push it, flush
    // when the chunk fills — the cold set never becomes resident. A cold row can
    // itself be variable-spilled (spilled before it was cold-evicted), so it is
    // resolved through the same `resolve_spilled` path as a resident instance to
    // keep the snapshot self-contained (skipped under control_only).
    for &key in cold {
        let mut snap = read_cold(key)?;
        if snap.instance.variables_spilled && !control_only {
            resolve_spilled(&mut snap)?;
        }
        chunk.push(snap);
        if chunk.len() >= STREAM_CHUNK_INSTANCES {
            flush_chunk(&mut w, &mut chunk, false)?;
        }
    }

    // Terminal frame: flushes any remainder and marks a clean end-of-stream.
    flush_chunk(&mut w, &mut chunk, true)?;
    w.flush()?;
    w.into_inner().map_err(|e| e.into_error())
}

/// The off-heap stores a streaming write resolves against (#1337). Bundled to
/// keep [`write_streaming_snapshot_from_stores`]'s arity readable. Each tier is
/// optional (a journal may run without spill, cold, or a lean var store); a
/// missing tier that a captured row needs fails the write closed.
#[derive(Clone, Default)]
pub struct SpillStores {
    /// The cold tier's store: whole-instance `InstanceSnapshot` rows.
    pub cold: Option<Arc<VarSpillStore>>,
    /// The classic variable-spill cache.
    pub spill: Option<Arc<VarSpillStore>>,
    /// The lean mode's authoritative variable store.
    pub varstore: Option<Arc<VarStore>>,
    /// Legacy fallback tier consulted before a lean var-store miss is declared a
    /// definitive absence (#1574 review): the cold store holds whole-instance
    /// rows (with their variables inline) for instances that were cold-shed, so
    /// a var-store miss for such an instance is a routing artifact, not a loss.
    /// [`Journal::peek_spilled_variables`](crate::journal::Journal) makes the
    /// same check (spill-or-cold) before refusing to declare a loss; without it
    /// here a cold-only configuration quarantines recoverable variables.
    pub legacy: Option<Arc<VarSpillStore>>,
    /// Where a DEFINITIVELY absent row (readable store, no row) is recorded
    /// before the write fails closed (#1447), so the off-thread Raft snapshot
    /// writer still reports the orphan to the leader-propose machinery.
    pub absences: Option<crate::journal::OrphanInbox>,
    /// Row pins taken at capture (#1880): they keep every captured off-heap
    /// row readable until the write is done. See [`crate::varspill::RowPin`].
    pub pins: Vec<crate::varspill::RowPin>,
    /// Capture-bound stable read view of `varstore` (#1893): resolves each
    /// lean payload as of the capture, never a newer re-spilled one. See
    /// [`crate::varstore::VarPin`].
    pub varstore_pin: Option<crate::varstore::VarPin>,
    /// Receives the key of a captured off-heap row this write cannot resolve
    /// (missing or unreadable), so the journal's next capture re-peeks it on
    /// the engine actor (#3579).
    pub revalidate: Option<crate::offheap_validation::RevalidateSignal>,
}

/// Store-backed streaming write (#1337): the production entry point. Streams
/// `capture` (control skeleton + resident payloads) plus the cold set to `path`,
/// resolving off-heap rows against the wired stores:
///
/// - a **cold** instance's whole `InstanceSnapshot` is read row-by-row from
///   `stores.cold` (never becoming resident);
/// - a **variable-spilled** resident instance's payload is read from
///   `stores.varstore` (lean mode) or `stores.spill` (classic), and its spilled
///   flag cleared in the serialized copy so the snapshot is self-contained.
///
/// `control_only` (the lean checkpoint, #1463 review) instead serializes a
/// variable-spilled placeholder **as-is**: the authoritative var store holds the
/// payload in lockstep, so the snapshot stays variable-free by design and the
/// placeholder is never resolved.
///
/// Purely synchronous and owning only `Arc` store handles — safe to call from a
/// blocking task off the engine actor. Fail-closed: any unreadable/absent row
/// aborts the write and removes the partial file. So does `admit` ([`Admit`]).
#[allow(clippy::too_many_arguments)]
pub fn write_streaming_snapshot_from_stores(
    path: &Path,
    header_line: &str,
    covered_events: u64,
    base_id: Option<u64>,
    capture: StreamingCapture,
    cold_keys: &[Key],
    stores: SpillStores,
    control_only: bool,
    admit: Admit<'_>,
) -> std::io::Result<()> {
    let SpillStores {
        cold: cold_store,
        spill: spill_store,
        varstore,
        legacy,
        absences,
        pins,
        varstore_pin,
        revalidate,
    } = stores;
    // Shared by both readers; held until the write is done (#1880, #1885).
    let pins = Arc::new(pins);
    // Off the engine actor: decompose a deferred capture here (#3218).
    let (control, resident) = capture.into_parts();
    let req = StreamWrite {
        path,
        header_line,
        covered_events,
        base_id,
        control,
        instances: resident,
        cold: cold_keys,
        read_cold: {
            let absences = absences.clone();
            let pins = Arc::clone(&pins);
            let revalidate = revalidate.clone();
            move |key| {
                read_cold_from_store(key, cold_store.as_ref(), absences.as_ref(), &pins)
                    .inspect_err(|_| raise_revalidate(revalidate.as_ref(), key))
            }
        },
        resolve_spilled: move |snap| {
            let key = snap.instance.key;
            resolve_spilled_from_stores(
                snap,
                varstore.as_ref(),
                spill_store.as_ref(),
                legacy.as_ref(),
                absences.as_ref(),
                &pins,
                varstore_pin.as_ref(),
            )
            .inspect_err(|_| raise_revalidate(revalidate.as_ref(), key))
        },
        control_only,
    };
    write_streaming_snapshot_admitted(req, admit).map(drop)
}

/// Reads a streaming snapshot back, invoking `restore_control` with the control
/// skeleton (and covered-event count) first and then `restore` with each
/// instance one at a time, so the restore peak is bounded by one chunk rather
/// than the whole instance set.
///
/// Fail-closed on a torn write: if the stream ends without the terminal `end`
/// frame, this returns `Err` (the snapshot is incomplete and must not be used as
/// a recovery point).
pub fn read_streaming_snapshot<R>(
    path: &Path,
    restore_control: impl FnMut(EngineSnapshot, u64),
    restore: R,
) -> std::io::Result<()>
where
    R: FnMut(InstanceSnapshot),
{
    let file = File::open(path)?;
    read_streaming_snapshot_from(file, restore_control, restore)
}

/// The reader-from counterpart of [`read_streaming_snapshot`]: streams from any
/// positioned [`std::io::Read`] (e.g. an already-open, rewound snapshot file), so
/// a caller that holds the file handle (the Raft install path) does not reopen
/// it. The reader is wrapped in a `BufReader` internally.
pub fn read_streaming_snapshot_from<RD, R>(
    reader: RD,
    restore_control: impl FnMut(EngineSnapshot, u64),
    restore: R,
) -> std::io::Result<()>
where
    RD: std::io::Read,
    R: FnMut(InstanceSnapshot),
{
    read_streaming_snapshot_based_from(reader, restore_control, restore).map(|_| ())
}

/// [`read_streaming_snapshot`] that also returns the control frame's rebase-floor
/// identity (#1405; `None` when absent, incl. the legacy headerless layout).
pub fn read_streaming_snapshot_based<R>(
    path: &Path,
    restore_control: impl FnMut(EngineSnapshot, u64),
    restore: R,
) -> std::io::Result<Option<u64>>
where
    R: FnMut(InstanceSnapshot),
{
    let file = open_frames(path)?;
    read_streaming_snapshot_based_from(file, restore_control, restore)
}

/// Opens a journal snapshot to read its frames.
fn open_frames(path: &Path) -> std::io::Result<impl Read> {
    let file = File::open(path)?;
    #[cfg(test)]
    let file = read_fault::wrap(path, file)?;
    Ok(file)
}

/// Test-only fault injection for [`open_frames`] (#4610): this thread's reads
/// of an armed file fail with an OS error halfway through.
#[cfg(test)]
pub(crate) mod read_fault {
    use std::cell::RefCell;
    use std::fs::File;
    use std::io::{Error, Read, Result};
    use std::path::{Path, PathBuf};

    /// The raw OS error of an injected failure: `EIO`, or
    /// `ERROR_IO_DEVICE`.
    pub(crate) const OS_ERROR: i32 = if cfg!(windows) { 1117 } else { 5 };

    thread_local! {
        static ARMED: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    }

    /// Arms `path`, or disarms the thread.
    pub(crate) fn arm(path: Option<&Path>) {
        ARMED.with(|a| *a.borrow_mut() = path.map(Path::to_path_buf));
    }

    struct Failing;

    impl Read for Failing {
        fn read(&mut self, _: &mut [u8]) -> Result<usize> {
            Err(Error::from_raw_os_error(OS_ERROR))
        }
    }

    pub(super) fn wrap(path: &Path, file: File) -> Result<Box<dyn Read>> {
        if ARMED.with(|a| a.borrow().as_deref() != Some(path)) {
            return Ok(Box::new(file));
        }
        let half = file.metadata()?.len() / 2;
        Ok(Box::new(file.take(half).chain(Failing)))
    }
}

fn read_streaming_snapshot_based_from<RD, R>(
    reader: RD,
    mut restore_control: impl FnMut(EngineSnapshot, u64),
    mut restore: R,
) -> std::io::Result<Option<u64>>
where
    RD: std::io::Read,
    R: FnMut(InstanceSnapshot),
{
    let mut reader = BufReader::new(reader);

    // Line 1: the envelope header (its format version is validated by the caller
    // before this is invoked). The line is consumed to advance past it; the body
    // is not inspected here.
    let mut header_line = String::new();
    if reader.read_line(&mut header_line)? == 0 {
        return Err(invalid_data("streaming snapshot is empty (no header)"));
    }

    // Legacy fallback (#1464 review): a snapshot written by a build predating the
    // chunked sidecar framing is ONE headerless `EngineSnapshot` JSON value (the
    // pre-#1337 layout), with no envelope header line. Mistaking its first line
    // for a header would consume it and then fail with "no control frame",
    // breaking boot recovery / install of a durable pre-upgrade snapshot (the
    // #1065 replay-compat class). Detect the legacy shape — line 1 is NOT an
    // envelope header — and decode the WHOLE stream as a single `EngineSnapshot`,
    // then replay it through the same control/per-instance restore contract so
    // the caller cannot tell the difference. The envelope marker `format_version`
    // is fixed-for-all-time (see `seglog::SnapshotHeader`), so its presence on
    // line 1 unambiguously marks the chunked framing; its absence marks legacy.
    if !is_envelope_header_line(&header_line) {
        return restore_legacy_headerless_snapshot(header_line, reader, restore_control, restore)
            .map(|()| None);
    }

    // Check the header's format version BEFORE decoding the payload (#4158):
    // a snapshot written by a newer release must be refused with the
    // operator-actionable downgrade message, not a raw decode error from a
    // payload shape this build does not know.
    let format_version = envelope_format_version(&header_line);
    if let Some(found) = format_version
        && found > u64::from(nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION)
    {
        return Err(invalid_data(&newer_release_message(found, None)));
    }

    // Line 2: the control frame.
    let mut control_line = String::new();
    if reader.read_line(&mut control_line)? == 0 {
        return Err(invalid_data("streaming snapshot has no control frame"));
    }
    let control_frame: ControlFrame = serde_json::from_str(&control_line)
        .map_err(|e| control_frame_decode_error(format_version, &control_line, e))?;
    let base_id = control_frame.base_id;
    restore_control(control_frame.control, control_frame.covered_events);

    // Remaining lines: instance chunk frames until the terminal `end` frame.
    let mut saw_end = false;
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let chunk: InstanceChunk = serde_json::from_str(trimmed).map_err(into_invalid_data)?;
        let end = chunk.end;
        for snap in chunk.instances {
            restore(snap);
        }
        if end {
            saw_end = true;
            break;
        }
    }
    if !saw_end {
        return Err(invalid_data(
            "streaming snapshot is truncated (no terminal frame); refusing to \
             restore an incomplete instance set",
        ));
    }
    Ok(base_id)
}

/// The `format_version` of an envelope header line, if it parses as one.
fn envelope_format_version(header_line: &str) -> Option<u64> {
    serde_json::from_str::<serde_json::Value>(header_line.trim())
        .ok()?
        .get("format_version")?
        .as_u64()
}

/// The refusal for a snapshot that may come from a newer release (#4158).
/// `decode` carries the underlying decode error, kept so real corruption is
/// never hidden behind the downgrade message.
fn newer_release_message(found: u64, decode: Option<&str>) -> String {
    let supported = nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION;
    let mut msg = format!(
        "snapshot (format version {found}) may be data from a newer release: this binary \
         supports snapshot format version at most {supported}; downgrading is not supported, \
         start a binary at least as new as the one that wrote this data"
    );
    if let Some(decode) = decode {
        msg.push_str(&format!(" (snapshot decode error: {decode})"));
    }
    msg
}

/// Maps a control-frame decode failure to an error (#4158). When the frame's
/// engine skeleton is keyed by a control key this build does not know (the
/// latch fence a newer release writes, see [`control_frame_key`]), or the
/// header version is unknown, the snapshot may be from a newer release: say so,
/// keeping the decode error. Otherwise it is plain corruption.
fn control_frame_decode_error(
    format_version: Option<u64>,
    control_line: &str,
    e: serde_json::Error,
) -> std::io::Error {
    let unknown_key = match serde_json::from_str::<serde_json::Value>(control_line.trim()) {
        Ok(serde_json::Value::Object(map)) => {
            !KNOWN_CONTROL_FRAME_KEYS
                .iter()
                .any(|k| map.contains_key(*k))
                && map.keys().any(|k| k.ends_with("control"))
        }
        _ => false,
    };
    match format_version {
        Some(found) if unknown_key => {
            invalid_data(&newer_release_message(found, Some(&e.to_string())))
        }
        None => invalid_data(&format!(
            "snapshot of unknown format version may be data from a newer release; \
             downgrading is not supported (snapshot decode error: {e})"
        )),
        Some(_) => into_invalid_data(e),
    }
}

fn into_invalid_data(e: serde_json::Error) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, e)
}

fn invalid_data(msg: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg.to_string())
}

/// Whether a snapshot's first line is the always-parseable envelope header that
/// prefixes the chunked sidecar framing. The header shape is fixed for all time
/// (`seglog::SnapshotHeader`: `{"format_version":N,"incarnation":…,…}`), so the
/// `format_version` key is the unambiguous marker. A legacy headerless snapshot
/// is a bare `EngineSnapshot` (`{"state":…,"partition_id":…,…}`) whose first line
/// never carries `format_version`, so this cleanly separates the two layouts.
///
/// The check parses the line as a generic JSON object and looks for the key,
/// rather than a brittle substring match, so a legacy payload that happened to
/// contain the substring inside a string value is not misclassified.
fn is_envelope_header_line(line: &str) -> bool {
    let Ok(serde_json::Value::Object(map)) = serde_json::from_str::<serde_json::Value>(line.trim())
    else {
        return false;
    };
    map.contains_key("format_version")
}

/// Restores a **legacy headerless** snapshot: a single bare `EngineSnapshot`
/// JSON value (the pre-#1337 layout), with no envelope header and no chunk
/// framing. `first_line` is the already-consumed first line of the stream;
/// `reader` yields the remainder. The whole body is decoded as one
/// `EngineSnapshot` (exactly as the pre-#1337 reader did with
/// `serde_json::from_reader`), then decomposed and replayed through the
/// streaming contract: `restore_control` once with the control skeleton, then
/// `restore` once per instance.
///
/// A legacy snapshot pre-dates self-contained spill metadata, so it carries no
/// `covered_events`; `0` is reported (the Raft install/boot callers take the log
/// position from the snapshot `meta.last_log_id`, not the in-file count, and the
/// reassembly reader ignores it). Memory note: a legacy file was always read
/// whole, so buffering it here matches the legacy read's footprint — the bounded
/// streaming path applies only to the new chunked framing.
fn restore_legacy_headerless_snapshot<R, RD>(
    first_line: String,
    mut reader: BufReader<RD>,
    mut restore_control: impl FnMut(EngineSnapshot, u64),
    mut restore: R,
) -> std::io::Result<()>
where
    R: FnMut(InstanceSnapshot),
    RD: std::io::Read,
{
    // Reassemble the full body: the consumed first line plus the rest of the
    // stream. A legacy snapshot is a single compact JSON value, so it is one
    // logical document even if it spans multiple lines.
    let mut body = first_line;
    reader.read_to_string(&mut body)?;
    let snapshot: EngineSnapshot = serde_json::from_str(&body).map_err(into_invalid_data)?;

    // Split the whole snapshot into the control skeleton + one self-contained
    // payload per instance, then replay them through the streaming contract so a
    // caller (e.g. `read_streaming_engine_snapshot_from`) restores a legacy file
    // exactly as it does a chunked one.
    let EngineSnapshot {
        state,
        partition_id,
        next_local,
        num_partitions,
        now,
        start_dispatch_rr,
        raft_applied,
    } = snapshot;
    let (control_state, instances) =
        nanobpmn_engine_core::Engine::decompose_state_for_streaming(state);
    let control = EngineSnapshot {
        state: control_state,
        partition_id,
        next_local,
        num_partitions,
        now,
        start_dispatch_rr,
        raft_applied,
    };
    restore_control(control, 0);
    for snap in instances {
        restore(snap);
    }
    Ok(())
}

/// Reads a streaming snapshot from a positioned reader and reassembles the full,
/// self-contained [`EngineSnapshot`] (control skeleton + every instance payload
/// restored into it). Used where the whole working set is about to become
/// resident anyway — a Raft snapshot install or a boot restore — so a single
/// materialized snapshot is the goal, but the *read* still streams chunk-by-chunk
/// rather than holding the whole serialized body as one `Vec<u8>`.
pub fn read_streaming_engine_snapshot_from<RD: std::io::Read>(
    reader: RD,
) -> std::io::Result<EngineSnapshot> {
    let acc: std::cell::RefCell<Option<EngineSnapshot>> = std::cell::RefCell::new(None);
    read_streaming_snapshot_from(
        reader,
        |control, _covered| *acc.borrow_mut() = Some(control),
        |snap| {
            let mut guard = acc.borrow_mut();
            if let Some(acc) = guard.as_mut() {
                nanobpmn_engine_core::restore_instance_snapshot(&mut acc.state, snap);
            }
        },
    )?;
    let engine = acc
        .into_inner()
        .ok_or_else(|| invalid_data("streaming snapshot had no control frame"))?;
    // Raft boot / snapshot install read through here, headerless legacy
    // snapshots included: refuse an in-flight legacy event-gateway race
    // exactly as the local loader does (#2004).
    crate::seglog::refuse_legacy_event_gateway_races([&engine]).map_err(std::io::Error::other)?;
    Ok(engine)
}

/// The path-based counterpart of [`read_streaming_engine_snapshot_from`].
pub fn read_streaming_engine_snapshot(path: &Path) -> std::io::Result<EngineSnapshot> {
    let file = File::open(path)?;
    read_streaming_engine_snapshot_from(file)
}

// ----------------------------------------------------------------------------
// Multi-partition combined streaming snapshot (#1463).
//
// The multi-partition `msnapshot.bin` carries one engine per OWNED partition.
// Its v3 framing reuses the same bounded-chunk idea, generalized so each
// instance chunk is tagged with the partition it belongs to:
//
// ```text
// {"format_version":3,…}\n                                            (header)
// {"partition":0,"covered_events":…,"control":{…}}\n        (control frame ×P)
// {"partition":0,"instances":[<InstanceSnapshot>, …]}\n    (chunk frame ×N)
// {"partition":-,"instances":[],"end":true}\n                     (terminal)
// ```
//
// Control frames carry no instances (each partition's skeleton); every instance
// payload — resident or cold — streams through the shared bounded chunk frames,
// so no partition's whole cold set is ever resident at once.
// ----------------------------------------------------------------------------

/// One partition's control frame in a combined multi-partition snapshot.
#[derive(serde::Serialize, serde::Deserialize)]
struct MultiControlFrame {
    partition: u64,
    covered_events: u64,
    control: EngineSnapshot,
    /// The partition's rebase-floor identity (#1405), see [`ControlFrame`].
    /// Additive: absent decodes as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_id: Option<u64>,
    /// See [`MultiMarks::control_only`]. Additive: absent decodes as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control_only: Option<bool>,
}

/// One instance chunk in a combined multi-partition snapshot, tagged with the
/// partition its instances belong to so the reader restores each into the right
/// partition's engine. `end` marks the terminal frame (fail-closed on a torn
/// write, exactly like the single-partition stream).
#[derive(serde::Serialize, serde::Deserialize)]
struct MultiInstanceChunk {
    partition: u64,
    instances: Vec<InstanceSnapshot>,
    #[serde(default)]
    end: bool,
}

/// Streams a combined multi-partition snapshot to `path` without ever holding
/// any partition's whole cold set in memory (#1463). `entries` is
/// `(partition, covered_events, capture, cold_keys, stores, control_only)` per
/// owned partition; each partition's control frame is written first, then every
/// partition's instances stream through shared bounded chunk frames (cold rows
/// read lazily from that partition's stores). `control_only` (the lean
/// checkpoint) serializes a variable-spilled placeholder as-is rather than
/// resolving it. Fail-closed and atomic (tmp + fsync + rename, partial file
/// removed on error), exactly like [`write_streaming_snapshot_from_stores`].
///
/// `marks` is what is stamped into each partition's control frame.
pub fn write_multi_streaming_snapshot(
    path: &Path,
    header_line: &str,
    entries: Vec<(u64, u64, StreamingCapture, Vec<Key>, SpillStores, bool)>,
    marks: &MultiMarks,
) -> std::io::Result<()> {
    write_multi_streaming_snapshot_with(
        path,
        header_line,
        entries,
        marks,
        &mut || Ok(()),
        sync_rename_dir,
    )
}

/// [`write_multi_streaming_snapshot`] with an injectable directory barrier
/// (production passes [`sync_rename_dir`]; tests inject a failure to pin the
/// crash-recovery guarantee of #4066). The barrier also runs BEFORE the rename
/// when a checkpoint is being replaced (#4065, see [`promote_snapshot_with`]);
/// a failure there leaves the old checkpoint at `path`.
///
/// **Guarantee when the post-rename barrier fails (#4066).** The rename has
/// already happened, so `path` holds the NEW, fully fsynced checkpoint and the error
/// propagates. After a crash the directory entry may hold either the OLD or
/// the NEW `msnapshot.bin`; each is a whole fsynced checkpoint. Because the
/// write returned an error, the maintenance tick skips `compact_multi` and
/// prune for that round, so the journal prefix the new checkpoint covers is
/// still retained (hot, or in the cold archive the old checkpoint's
/// compaction produced). Replay from EITHER checkpoint therefore rebuilds the
/// full history.
pub(crate) fn write_multi_streaming_snapshot_with(
    path: &Path,
    header_line: &str,
    entries: Vec<(u64, u64, StreamingCapture, Vec<Key>, SpillStores, bool)>,
    marks: &MultiMarks,
    admit: Admit<'_>,
    dir_barrier: impl FnMut(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let (staging, file) = Staging::create(&path.with_extension("tmp"))?;
    let outcome = write_multi_streaming_snapshot_inner(file, header_line, entries, marks);
    match outcome {
        Ok(f) => promote_snapshot_with(f, &staging, path, admit, dir_barrier).map(drop),
        Err(e) => {
            staging.discard();
            Err(e)
        }
    }
}

fn write_multi_streaming_snapshot_inner(
    file: File,
    header_line: &str,
    entries: Vec<(u64, u64, StreamingCapture, Vec<Key>, SpillStores, bool)>,
    marks: &MultiMarks,
) -> std::io::Result<File> {
    // Off the engine actor: decompose any deferred capture here (#3218).
    let entries: Vec<_> = entries
        .into_iter()
        .map(
            |(partition, covered, capture, cold_keys, stores, control_only)| {
                let (control, resident) = capture.into_parts();
                (
                    partition,
                    covered,
                    control,
                    resident,
                    cold_keys,
                    stores,
                    control_only,
                )
            },
        )
        .collect();
    let mut w = BufWriter::new(file);

    w.write_all(header_line.as_bytes())?;
    w.write_all(b"\n")?;

    // Every partition's control frame first (instance-free skeletons).
    for (partition, covered_events, control, _, _, _, _) in &entries {
        serde_json::to_writer(
            &mut w,
            &MultiControlFrame {
                partition: *partition,
                covered_events: *covered_events,
                control: control.clone(),
                base_id: marks.base_ids.get(partition).copied(),
                control_only: marks.control_only.get(partition).copied(),
            },
        )
        .map_err(into_invalid_data)?;
        w.write_all(b"\n")?;
    }

    // Then stream every partition's instances through shared bounded chunks.
    let mut chunk: Vec<(u64, InstanceSnapshot)> = Vec::with_capacity(STREAM_CHUNK_INSTANCES);
    for (partition, _covered, _control, resident, cold_keys, stores, control_only) in entries {
        let SpillStores {
            cold: cold_store,
            spill: spill_store,
            varstore,
            legacy,
            absences,
            pins,
            varstore_pin,
            revalidate,
        } = stores;
        // Reuse the single-partition spill-resolution closure logic per row.
        let resolve = |snap: &mut InstanceSnapshot| {
            let key = snap.instance.key;
            resolve_spilled_from_stores(
                snap,
                varstore.as_ref(),
                spill_store.as_ref(),
                legacy.as_ref(),
                absences.as_ref(),
                &pins,
                varstore_pin.as_ref(),
            )
            .inspect_err(|_| raise_revalidate(revalidate.as_ref(), key))
        };
        let push = |chunk: &mut Vec<(u64, InstanceSnapshot)>,
                    w: &mut BufWriter<File>,
                    mut snap: InstanceSnapshot|
         -> std::io::Result<()> {
            // Lean (control_only): serialize the spilled placeholder as-is — the
            // authoritative var store holds the payload. Self-contained: resolve.
            if snap.instance.variables_spilled && !control_only {
                resolve(&mut snap)?;
            }
            chunk.push((partition, snap));
            if chunk.len() >= STREAM_CHUNK_INSTANCES {
                flush_multi_chunk(w, chunk, false)?;
            }
            Ok(())
        };
        for snap in resident {
            push(&mut chunk, &mut w, snap)?;
        }
        for key in cold_keys {
            let snap = read_cold_from_store(key, cold_store.as_ref(), absences.as_ref(), &pins)
                .inspect_err(|_| raise_revalidate(revalidate.as_ref(), key))?;
            push(&mut chunk, &mut w, snap)?;
        }
    }
    flush_multi_chunk(&mut w, &mut chunk, true)?;
    w.flush()?;
    w.into_inner().map_err(|e| e.into_error())
}

fn flush_multi_chunk(
    w: &mut BufWriter<File>,
    chunk: &mut Vec<(u64, InstanceSnapshot)>,
    end: bool,
) -> std::io::Result<()> {
    if chunk.is_empty() && !end {
        return Ok(());
    }
    // A chunk may span partitions; emit one frame per contiguous partition run
    // so each frame is single-partition (simpler reader). For the common case
    // (one partition's rows per chunk) this is exactly one frame. Drain takes
    // ownership safely — no unsafe, no leak.
    let taken = std::mem::take(chunk);
    let mut runs: Vec<(u64, Vec<InstanceSnapshot>)> = Vec::new();
    for (partition, snap) in taken {
        match runs.last_mut() {
            Some((p, batch)) if *p == partition => batch.push(snap),
            _ => runs.push((partition, vec![snap])),
        }
    }
    for (partition, batch) in runs {
        let frame = MultiInstanceChunk {
            partition,
            instances: batch,
            end: false,
        };
        serde_json::to_writer(&mut *w, &frame).map_err(into_invalid_data)?;
        w.write_all(b"\n")?;
    }
    if end {
        let frame = MultiInstanceChunk {
            partition: 0,
            instances: Vec::new(),
            end: true,
        };
        serde_json::to_writer(&mut *w, &frame).map_err(into_invalid_data)?;
        w.write_all(b"\n")?;
    }
    Ok(())
}

/// Resolves a variable-spilled instance's payload from the wired stores,
/// mirroring [`write_streaming_snapshot_from_stores`]'s fail-closed semantics
/// (a lean var-store miss with a surviving legacy spill row is refused).
/// Reads a cold instance's row, failing closed when absent or unreadable. A
/// DEFINITIVE absence is recorded in `absences` first (#1447).
/// Records `key` as a row the writer could not resolve, so the next capture
/// re-peeks it on the engine actor (#3579).
fn raise_revalidate(signal: Option<&crate::offheap_validation::RevalidateSignal>, key: Key) {
    if let Some(signal) = signal {
        signal.raise(key);
    }
}

fn read_cold_from_store(
    key: Key,
    cold_store: Option<&Arc<VarSpillStore>>,
    absences: Option<&crate::journal::OrphanInbox>,
    pins: &[crate::varspill::RowPin],
) -> std::io::Result<InstanceSnapshot> {
    let store = cold_store
        .ok_or_else(|| invalid_data("cold index references a key but no cold store is wired"))?;
    match store
        .try_get_cold_as_of(key, pins)
        .map_err(|e| invalid_data(&e.to_string()))?
    {
        Some(snap) => Ok(snap),
        None => {
            if let Some(absences) = absences {
                absences.record(key, nanobpmn_engine_core::OrphanKind::Cold);
            }
            Err(invalid_data(&format!(
                "cold instance {key} has no row in the spill store"
            )))
        }
    }
}

fn resolve_spilled_from_stores(
    snap: &mut InstanceSnapshot,
    varstore: Option<&Arc<VarStore>>,
    spill_store: Option<&Arc<VarSpillStore>>,
    legacy: Option<&Arc<VarSpillStore>>,
    absences: Option<&crate::journal::OrphanInbox>,
    pins: &[crate::varspill::RowPin],
    varstore_pin: Option<&crate::varstore::VarPin>,
) -> std::io::Result<()> {
    let key = snap.instance.key;
    let resolved = if let Some(vs) = varstore {
        match vs
            .try_get_as_of(key, varstore_pin)
            .map_err(|e| invalid_data(&e.to_string()))?
        {
            Some(vars) => Some(vars),
            None => {
                // A lean var-store miss is a definitive absence ONLY once the
                // legacy tier (spill-or-cold, mirroring
                // `Journal::peek_spilled_variables`) is wired and also has no
                // row (#1574 review): a cold-shed instance's payload lives in
                // its cold row, so a cold-only configuration must not report
                // the miss as a loss.
                let legacy = spill_store.or(legacy);
                let Some(legacy_store) = legacy else {
                    // No legacy tier to check: the miss proves nothing about a
                    // possibly unmigrated legacy row — fail closed, do NOT
                    // record an absence.
                    return Err(invalid_data(&format!(
                        "spilled instance {key}: var store has no row and no legacy \
                         spill/cold tier is wired to rule out an unmigrated legacy row; \
                         refusing to declare the payload lost"
                    )));
                };
                // The legacy tier holds a payload in EITHER its variable-spill
                // row or its whole-instance cold row (which carries variables
                // inline); either means the payload survives.
                let legacy_row = legacy_store
                    .try_has_legacy_payload_as_of(key, pins)
                    .map_err(|e| invalid_data(&e.to_string()))?;
                if legacy_row {
                    return Err(invalid_data(&format!(
                        "spilled instance {key}: var store has no row but a legacy \
                         spill/cold row exists (unmigrated lean-over-legacy state); \
                         refusing to seal a potentially stale payload"
                    )));
                }
                None
            }
        }
    } else if let Some(sp) = spill_store {
        sp.try_get_as_of(key, pins)
            .map_err(|e| invalid_data(&e.to_string()))?
    } else {
        None
    };
    match resolved {
        Some(vars) => {
            snap.instance.variables = Arc::new(vars);
            snap.instance.variables_spilled = false;
            Ok(())
        }
        None => {
            // Only a wired, readable tier's miss is a definitive absence.
            if (varstore.is_some() || spill_store.is_some())
                && let Some(absences) = absences
            {
                absences.record(key, nanobpmn_engine_core::OrphanKind::Resident);
            }
            Err(invalid_data(&format!(
                "spilled instance {key} has no variable row in any wired store"
            )))
        }
    }
}

/// Reads a combined multi-partition streaming snapshot back into a map from
/// global partition id to `(covered_events, EngineSnapshot)`, streaming each
/// instance chunk into its partition's skeleton as it arrives (#1463).
/// Fail-closed on a torn write (no terminal `end` frame).
pub fn read_multi_streaming_snapshot(
    path: &Path,
) -> std::io::Result<std::collections::BTreeMap<u64, (u64, EngineSnapshot)>> {
    read_multi_streaming_snapshot_based(path).map(|(map, _)| map)
}

/// Per-partition rebase-floor identities read from a combined snapshot's
/// control frames (#1405); a partition without one is absent.
pub type MultiBaseIds = std::collections::BTreeMap<u64, u64>;

/// What each partition's control frame in a combined snapshot records about it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultiMarks {
    pub base_ids: MultiBaseIds,
    /// Whether the entry leaves its instances' variables to the var store
    /// (`true`) or holds them itself (`false`) (#4561). A partition is absent
    /// when the entry was written before this was recorded.
    pub control_only: std::collections::BTreeMap<u64, bool>,
}

/// [`read_multi_streaming_snapshot`] plus each partition's [`MultiMarks`].
#[allow(clippy::type_complexity)]
pub fn read_multi_streaming_snapshot_based(
    path: &Path,
) -> std::io::Result<(
    std::collections::BTreeMap<u64, (u64, EngineSnapshot)>,
    MultiMarks,
)> {
    let mut marks = MultiMarks::default();
    let mut reader = BufReader::new(open_frames(path)?);

    // Line 1: envelope header (validated by the caller).
    let mut header_line = String::new();
    if reader.read_line(&mut header_line)? == 0 {
        return Err(invalid_data(
            "multi streaming snapshot is empty (no header)",
        ));
    }

    let mut map: std::collections::BTreeMap<u64, (u64, EngineSnapshot)> =
        std::collections::BTreeMap::new();
    let mut saw_end = false;
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // Distinguish a control frame from a chunk frame by the presence of the
        // `control` key (control frames carry it; chunk frames carry
        // `instances`). Parse generically first.
        let value: serde_json::Value = serde_json::from_str(trimmed).map_err(into_invalid_data)?;
        if value.get("control").is_some() {
            let frame: MultiControlFrame =
                serde_json::from_value(value).map_err(into_invalid_data)?;
            if let Some(id) = frame.base_id {
                marks.base_ids.insert(frame.partition, id);
            }
            if let Some(control_only) = frame.control_only {
                marks.control_only.insert(frame.partition, control_only);
            }
            map.insert(frame.partition, (frame.covered_events, frame.control));
        } else {
            let chunk: MultiInstanceChunk =
                serde_json::from_value(value).map_err(into_invalid_data)?;
            let end = chunk.end;
            if !chunk.instances.is_empty() {
                let entry = map.get_mut(&chunk.partition).ok_or_else(|| {
                    invalid_data(&format!(
                        "multi snapshot chunk for unknown partition {}",
                        chunk.partition
                    ))
                })?;
                for snap in chunk.instances {
                    nanobpmn_engine_core::restore_instance_snapshot(&mut entry.1.state, snap);
                }
            }
            if end {
                saw_end = true;
                break;
            }
        }
    }
    if !saw_end {
        return Err(invalid_data(
            "multi streaming snapshot is truncated (no terminal frame); refusing to \
             restore an incomplete instance set",
        ));
    }
    Ok((map, marks))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (unit tests)"
)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Promotes the file `f` a test wrote at `tmp`.
    fn promote(
        f: std::fs::File,
        tmp: &std::path::Path,
        path: &std::path::Path,
        dir_barrier: impl FnMut(&std::path::Path) -> std::io::Result<()>,
    ) -> std::io::Result<std::fs::File> {
        let staging = staged(&f, tmp);
        super::promote_snapshot_with(f, &staging, path, &mut || Ok(()), dir_barrier)
    }

    /// The [`super::Staging`] of a file `f` a test wrote at `tmp`.
    fn staged(f: &std::fs::File, tmp: &std::path::Path) -> super::Staging {
        super::Staging {
            path: tmp.to_path_buf(),
            identity: super::FileIdentity::of(f).unwrap(),
        }
    }

    /// #4610: a file whose identity cannot be read is refused, and removed,
    /// before any body is written to it.
    #[test]
    fn an_unidentifiable_staging_file_is_removed_before_it_has_a_body() {
        let d = tmp_path("staging-identity").parent().unwrap().to_path_buf();
        let tmp = d.join("s.tmp");
        let res = super::Staging::create_with(&tmp, |f| {
            assert_eq!(f.metadata()?.len(), 0);
            Err(std::io::Error::other("no identity"))
        });
        assert!(res.is_err());
        assert!(!tmp.exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #3927 review: a staging path replaced after serialization (the
    /// writer's handle is no longer what `tmp` names) is never promoted, even
    /// when the replacement has the same size and timestamp (#4610).
    #[test]
    fn swapped_staging_path_is_not_promoted() {
        let d = tmp_path("promote-swap").parent().unwrap().to_path_buf();
        let (tmp, fin) = (d.join("s.tmp"), d.join("snapshot.9.bin"));
        std::fs::write(&tmp, b"captured").unwrap();
        let held = std::fs::OpenOptions::new().write(true).open(&tmp).unwrap();
        let staging = staged(&held, &tmp);
        // Swap: move the serialized file away and put different bytes at `tmp`.
        std::fs::rename(&tmp, d.join("moved")).unwrap();
        std::fs::write(&tmp, b"impostor").unwrap();
        let impostor = std::fs::OpenOptions::new().write(true).open(&tmp).unwrap();
        let mtime = held.metadata().unwrap().modified().unwrap();
        impostor.set_modified(mtime).unwrap();
        assert!(
            super::promote_snapshot_with(held, &staging, &fin, &mut || Ok(()), |_| Ok(())).is_err()
        );
        assert!(!fin.exists(), "a swapped staging file must not be promoted");
        // It is not the writer's file, so the writer does not delete it either.
        assert_eq!(std::fs::read(&tmp).unwrap(), b"impostor");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #4610: a promotion that fails before its rename leaves no staging file.
    #[test]
    fn a_promotion_that_fails_before_the_rename_drops_its_staging_file() {
        let d = tmp_path("promote-staging").parent().unwrap().to_path_buf();
        let (tmp, fin) = (d.join("s.tmp"), d.join("msnapshot.bin"));
        std::fs::write(&fin, b"old").unwrap();
        std::fs::write(&tmp, b"new").unwrap();
        let f = std::fs::OpenOptions::new().write(true).open(&tmp).unwrap();
        let staging = staged(&f, &tmp);
        let fail = |_: &std::path::Path| Err(std::io::Error::other("sync"));
        assert!(super::promote_snapshot_with(f, &staging, &fin, &mut || Ok(()), fail).is_err());
        assert_eq!(std::fs::read(&fin).unwrap(), b"old");
        assert!(!tmp.exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #4520: a snapshot that is not admitted once it is staged leaves the
    /// previous checkpoint, and nothing else. It is complete by then.
    #[test]
    fn a_snapshot_that_is_not_admitted_keeps_the_previous_one() {
        let d = tmp_path("promote-admit").parent().unwrap().to_path_buf();
        let (tmp, fin) = (d.join("s.tmp"), d.join("msnapshot.bin"));
        std::fs::write(&fin, b"old").unwrap();
        std::fs::write(&tmp, b"new").unwrap();
        let f = std::fs::OpenOptions::new().write(true).open(&tmp).unwrap();
        let staging = staged(&f, &tmp);
        let mut refuse = || {
            assert_eq!(std::fs::read(&tmp)?, b"new");
            Err(std::io::Error::other("behind"))
        };
        let refused = super::promote_snapshot_with(f, &staging, &fin, &mut refuse, |_| Ok(()));
        assert_eq!(refused.unwrap_err().to_string(), "behind");
        assert_eq!(std::fs::read(&fin).unwrap(), b"old");
        assert!(!tmp.exists());
        assert!(!super::previous_checkpoint_path(&fin).exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn failed_dir_barrier_keeps_the_promoted_file() {
        use std::path::Path;
        let d = tmp_path("promote-barrier").parent().unwrap().to_path_buf();
        let fail = |_: &Path| -> std::io::Result<()> { Err(std::io::Error::other("sync")) };
        let wr = |p: &Path| std::fs::OpenOptions::new().write(true).open(p).unwrap();
        // A fresh candidate at a previously unused name is KEPT when the
        // barrier fails: a rebase may already have published a floor only it
        // satisfies.
        let (tmp, fin) = (d.join("a.tmp"), d.join("snapshot.1.bin"));
        std::fs::write(&tmp, b"first").unwrap();
        assert!(promote(wr(&tmp), &tmp, &fin, fail).is_err());
        assert_eq!(std::fs::read(&fin).unwrap(), b"first");
        assert!(!tmp.exists());
        // A file already at the final name is replaced, not rolled back, when
        // only the post-rename barrier fails.
        std::fs::write(&tmp, b"new").unwrap();
        let mut calls = 0;
        let fail_after_rename = |_: &Path| {
            calls += 1;
            if calls == 1 { Ok(()) } else { fail(&fin) }
        };
        assert!(promote(wr(&tmp), &tmp, &fin, fail_after_rename).is_err());
        // ...and keeps the fsynced replacement: a rollback would discard the
        // only snapshot matching a recovery floor the caller already published.
        assert_eq!(std::fs::read(&fin).unwrap(), b"new");
        assert!(!tmp.exists());
        // #4065: the replaced checkpoint stays reachable, intact, beside it.
        let prev = super::previous_checkpoint_path(&fin);
        assert_eq!(std::fs::read(&prev).unwrap(), b"first");
        // A successful overwrite replaces the contents and leaves no backup.
        std::fs::write(&tmp, b"new").unwrap();
        promote(wr(&tmp), &tmp, &fin, |_| Ok(())).unwrap();
        assert_eq!(std::fs::read(&fin).unwrap(), b"new");
        // ...and a durable promotion reaps the preserved copy.
        assert!(!prev.exists());
        // Success leaves the promoted file.
        let fin2 = d.join("snapshot.2.bin");
        std::fs::write(&tmp, b"x").unwrap();
        let held = promote(wr(&tmp), &tmp, &fin2, |_| Ok(())).unwrap();
        // #3927 review: the returned handle is open on the promoted file, so
        // its identity is the writer's output, not whatever a later pathname
        // lookup finds.
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let (h, p) = (held.metadata().unwrap(), std::fs::metadata(&fin2).unwrap());
            assert_eq!((h.dev(), h.ino()), (p.dev(), p.ino()));
        }
        drop(held);
        assert_eq!(std::fs::read(&fin2).unwrap(), b"x");
        let _ = std::fs::remove_dir_all(&d);
    }

    /// #4611 review: whatever sequence of barriers fails over consecutive
    /// promotions, a checkpoint whose directory entry is durable stays on disk.
    /// The barrier records the durable entries (name -> body) at each success;
    /// at every barrier and return, one of them must still be in place.
    #[test]
    fn a_durable_checkpoint_survives_every_barrier_failure_sequence() {
        use std::cell::RefCell;
        use std::path::Path;
        let wr = |p: &Path| std::fs::OpenOptions::new().write(true).open(p).unwrap();
        // Two promotions take at most 2 + 3 barriers.
        for mask in 0u32..1 << 5 {
            let d = tmp_path("promote-seq").parent().unwrap().to_path_buf();
            let (tmp, fin) = (d.join("m.tmp"), d.join("msnapshot.bin"));
            let prev = super::previous_checkpoint_path(&fin);
            let entries = || [&fin, &prev].map(|p| std::fs::read(p).ok());
            std::fs::write(&fin, b"0").unwrap();
            let durable = RefCell::new(entries());
            let check = |at: &str| {
                let now = entries();
                let kept = durable
                    .borrow()
                    .iter()
                    .flatten()
                    .any(|b| now.iter().flatten().any(|n| n == b));
                assert!(kept, "mask {mask:#b}, {at}: no durable checkpoint is left");
            };
            let mut calls = 0;
            for body in [b"1", b"2"] {
                std::fs::write(&tmp, body).unwrap();
                let before = std::fs::read(&fin).unwrap();
                let res = promote(wr(&tmp), &tmp, &fin, |_| {
                    check("barrier");
                    // The preserved entry must be durable before the rename.
                    if std::fs::read(&fin).unwrap() == body {
                        assert_eq!(
                            durable.borrow()[1].as_deref(),
                            Some(before.as_slice()),
                            "mask {mask:#b}: renamed over an unsynced backup"
                        );
                    }
                    calls += 1;
                    if mask & (1 << (calls - 1)) != 0 {
                        return Err(std::io::Error::other("sync"));
                    }
                    *durable.borrow_mut() = entries();
                    Ok(())
                });
                check("return");
                if res.is_ok() {
                    assert_eq!(std::fs::read(&fin).unwrap(), body);
                    assert!(!prev.exists());
                }
            }
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    /// The no-hard-link fallback copies the body and never truncates a target.
    #[test]
    fn copy_checkpoint_copies_and_never_overwrites() {
        let d = tmp_path("promote-copy").parent().unwrap().to_path_buf();
        let (from, to) = (d.join("a.bin"), d.join("a.bin.prev"));
        std::fs::write(&from, b"body").unwrap();
        super::copy_checkpoint(&from, &to).unwrap();
        assert_eq!(std::fs::read(&to).unwrap(), b"body");
        std::fs::write(&from, b"other").unwrap();
        assert!(super::copy_checkpoint(&from, &to).is_err());
        assert_eq!(std::fs::read(&to).unwrap(), b"body");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn sync_dir_of_maps_bare_filename_to_current_dir() {
        use std::path::Path;
        assert_eq!(
            super::sync_dir_of(Path::new("snapshot.bin")),
            Path::new(".")
        );
        assert_eq!(
            super::sync_dir_of(Path::new("d/snapshot.bin")),
            Path::new("d")
        );
        // The mapped directory takes the barrier on every platform.
        super::sync_rename_dir(Path::new("snapshot.bin")).unwrap();
    }

    use nanobpmn_engine_core::{
        Command, Engine, EngineSnapshot, InstanceSnapshot, ProcessBuilder, State, Value,
    };

    use super::*;

    fn demo() -> nanobpmn_engine_core::ProcessDefinition {
        ProcessBuilder::new("demo")
            .start_event("start")
            .service_task("work", "demo-work")
            .end_event("end")
            .connect("start", "work")
            .connect("work", "end")
            .build()
            .expect("valid demo process")
    }

    /// Builds an engine with `n` live instances, each carrying a `data` payload,
    /// parked on its `demo-work` job.
    fn engine_with_instances(n: usize) -> Engine {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(demo()))
            .expect("deploy");
        for i in 0..n {
            let mut vars = BTreeMap::new();
            vars.insert("data".to_string(), Value::Str(format!("payload-{i}")));
            engine
                .apply_command(Command::create_instance_with("demo", vars))
                .expect("create");
        }
        engine
    }

    fn tmp_path(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "nanobpmn-snapstream-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("snapshot.stream.bin")
    }

    /// A normalized, order-independent view of an engine's instances + payloads,
    /// used to assert a streaming round-trip is lossless.
    fn instance_view(engine: &Engine) -> Vec<(Key, String)> {
        let mut v: Vec<(Key, String)> = engine
            .state()
            .instances
            .values()
            .map(|inst| {
                let data = match inst.variables.get("data") {
                    Some(Value::Str(s)) => s.clone(),
                    other => panic!("instance {} missing payload: {other:?}", inst.key),
                };
                (inst.key, data)
            })
            .collect();
        v.sort();
        v
    }

    fn header_line() -> String {
        // Minimal always-parseable envelope header (the real one is stamped by
        // seglog; only its single-line shape matters to the stream framing).
        "{\"format_version\":3,\"incarnation\":1,\"engine_fingerprint\":\"test\"}".to_string()
    }

    // #1405: the rebase-floor identity rides in the v3 control frame (single and
    // multi), additively — absent means `None`, present round-trips verbatim.
    #[test]
    fn control_frames_round_trip_base_id_additively() {
        let engine = engine_with_instances(3);
        for base_id in [None, Some(0xfeed_u64)] {
            let (control, instances) =
                Engine::decompose_state_for_streaming(engine.state().clone());
            let path = tmp_path("base-id");
            write_streaming_snapshot(StreamWrite {
                path: &path,
                header_line: &header_line(),
                covered_events: 5,
                base_id,
                control: control_snapshot(&control, &engine),
                instances,
                cold: &[],
                read_cold: |_key| Err(invalid_data("no cold tier in this test")),
                resolve_spilled: |_snap| Ok(()),
                control_only: false,
            })
            .expect("streaming write");
            let control_line = std::fs::read_to_string(&path).unwrap();
            let control_line = control_line.lines().nth(1).unwrap();
            assert_eq!(control_line.contains("\"base_id\""), base_id.is_some());
            let got = read_streaming_snapshot_based(&path, |_, _| {}, |_| {}).unwrap();
            assert_eq!(got, base_id);
            let _ = std::fs::remove_dir_all(path.parent().unwrap());

            let (control, resident) = Engine::decompose_state_for_streaming(engine.state().clone());
            let path = tmp_path("multi-base-id");
            let written = MultiMarks {
                base_ids: base_id.map(|id| (0, id)).into_iter().collect(),
                control_only: base_id.map(|_| (0, true)).into_iter().collect(),
            };
            write_multi_streaming_snapshot(
                &path,
                &header_line(),
                vec![(
                    0,
                    5,
                    StreamingCapture::split(control_snapshot(&control, &engine), resident),
                    Vec::new(),
                    SpillStores::default(),
                    false,
                )],
                &written,
            )
            .expect("multi streaming write");
            let (map, marks) = read_multi_streaming_snapshot_based(&path).unwrap();
            assert_eq!(map.get(&0).map(|(c, _)| *c), Some(5));
            assert_eq!(marks, written);
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }
    }

    /// #2404 / #2660 rollback and mixed-version fence for the Raft snapshot
    /// path, whose readers skip the header version: the control skeleton is
    /// keyed by the newest latch the state carries, so a reader predating
    /// that latch refuses it (missing field) while this build reads all of
    /// them. A pre-#2404 reader requires `control`; a pre-#2578 reader (the
    /// #2404 one) accepts `control` or `latched_control` but must refuse a
    /// snapshot that may carry `pending_fanouts`, which it would drop. An
    /// unlatched snapshot keeps the `control` key so an old member installs
    /// it mid-roll.
    #[test]
    fn latched_control_frame_is_refused_by_the_pre_latch_reader() {
        /// Byte-for-byte the pre-#2404 control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreLatchControlFrame {
            covered_events: u64,
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#2578 (#2404) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreFanoutControlFrame {
            covered_events: u64,
            #[serde(alias = "latched_control")]
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#2827 (#2660) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PrePolicyControlFrame {
            covered_events: u64,
            #[serde(alias = "latched_control", alias = "fanout_control")]
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#2803 (#2827) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreRevisionControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control"
            )]
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#2906 (#2803) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreScriptToolsControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control"
            )]
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#3558 (#2906, v0.21 through v0.24.1)
        /// control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreTeardownControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control"
            )]
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#3455 (#3558) control frame shape: the
        /// readers a node downgraded onto a policy-bearing snapshot would run.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreEnforcementV2ControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control",
                alias = "teardown_control"
            )]
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#3464 (#3455) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreBoundaryListenersControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control",
                alias = "teardown_control",
                alias = "enforcement_control"
            )]
            control: EngineSnapshot,
        }
        /// Byte-for-byte the pre-#3606 (#3464) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreConfigDistributionControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control",
                alias = "teardown_control",
                alias = "enforcement_control",
                alias = "boundary_listeners_control"
            )]
            control: EngineSnapshot,
        }
        for mask in 0u16..512 {
            let (start_ack, fanout, policy, revision, script, teardown, boundary, fenced, config) = (
                mask & 1 != 0,
                mask & 2 != 0,
                mask & 4 != 0,
                mask & 8 != 0,
                mask & 16 != 0,
                mask & 32 != 0,
                mask & 64 != 0,
                mask & 128 != 0,
                mask & 256 != 0,
            );
            let engine = engine_with_instances(3);
            let (control, instances) =
                Engine::decompose_state_for_streaming(engine.state().clone());
            let mut snap = control_snapshot(&control, &engine);
            snap.state.start_dispatch_ack_latched = start_ack;
            snap.state.fanout_continuations_latched = fanout;
            snap.state.adhoc_script_tools_latched = script;
            snap.state.fanout_teardown_latched = teardown;
            snap.state.boundary_canceling_listeners_latched = boundary;
            // #3597: the enforcement-policy downgrade fence.
            snap.state.enforcement_policy_fenced = fenced;
            // #3606: the configuration-distribution fence, set through a
            // revision counter (sticky, survives snapshot recovery).
            if config {
                snap.state.cluster_variables.revision = 1;
            }
            // #2827: the policy fence, set through the policy itself (the
            // snapshot-only recovery shape: no latch, policy in force).
            if policy {
                snap.state.identity.enforcement.authorizations_enabled = true;
            }
            // #2803: the revision fence, set through revisions themselves
            // (the snapshot-only recovery shape: no latch, revisions held).
            if revision {
                snap.state.identity.revision = 1;
            }
            let path = tmp_path(&format!(
                "latched-{start_ack}-{fanout}-{policy}-{revision}-{script}-{teardown}-{boundary}-{fenced}-{config}"
            ));
            write_streaming_snapshot(StreamWrite {
                path: &path,
                header_line: &header_line(),
                covered_events: 7,
                base_id: None,
                control: snap,
                instances,
                cold: &[],
                read_cold: |_key| Err(invalid_data("no cold tier in this test")),
                resolve_spilled: |_snap| Ok(()),
                control_only: false,
            })
            .expect("streaming write");
            let text = std::fs::read_to_string(&path).expect("read back");
            let control_line = text.lines().nth(1).expect("control frame line");
            let pre_latch = serde_json::from_str::<PreLatchControlFrame>(control_line);
            assert_eq!(
                pre_latch.is_err(),
                start_ack
                    || fanout
                    || policy
                    || revision
                    || script
                    || teardown
                    || boundary
                    || fenced
                    || config,
                "a pre-#2404 reader must refuse iff any latch is set"
            );
            let pre_fanout = serde_json::from_str::<PreFanoutControlFrame>(control_line);
            assert_eq!(
                pre_fanout.is_err(),
                fanout || policy || revision || script || teardown || boundary || fenced || config,
                "a pre-#2578 reader must refuse iff the fan-out, policy, revision or script-tool latch is set"
            );
            let pre_policy = serde_json::from_str::<PrePolicyControlFrame>(control_line);
            assert_eq!(
                pre_policy.is_err(),
                policy || revision || script || teardown || boundary || fenced || config,
                "a pre-#2827 reader must refuse iff the policy, revisions or script-tool latch is set"
            );
            let pre_revision = serde_json::from_str::<PreRevisionControlFrame>(control_line);
            assert_eq!(
                pre_revision.is_err(),
                revision || script || teardown || boundary || fenced || config,
                "a pre-#2803 reader must refuse iff the revisions, script-tool, teardown, boundary-listener, policy-fence or config-distribution latch is set"
            );
            let pre_script = serde_json::from_str::<PreScriptToolsControlFrame>(control_line);
            assert_eq!(
                pre_script.is_err(),
                script || teardown || boundary || fenced || config,
                "a pre-#2906 reader must refuse iff the script-tool, teardown, boundary-listener, policy-fence or config-distribution latch is set"
            );
            // #3597: until the downgrade fence, a policy-bearing snapshot
            // keeps the format v0.24.1 (which enforces the policy) reads, so
            // a rolling upgrade keeps quorum; once fenced, a pre-#3455
            // reader must refuse it.
            let pre_enforcement =
                serde_json::from_str::<PreEnforcementV2ControlFrame>(control_line);
            assert_eq!(
                pre_enforcement.is_err(),
                fenced || boundary || config,
                "a pre-#3455 reader must refuse iff the policy-fence, boundary-listener or config-distribution latch is set"
            );
            let pre_teardown = serde_json::from_str::<PreTeardownControlFrame>(control_line);
            assert_eq!(
                pre_teardown.is_err(),
                fenced || teardown || boundary || config,
                "a pre-#3558 (v0.24.1) reader must refuse iff the policy-fence, forced-teardown, boundary-listener or config-distribution latch is set"
            );
            let pre_boundary =
                serde_json::from_str::<PreBoundaryListenersControlFrame>(control_line);
            assert_eq!(
                pre_boundary.is_err(),
                boundary || config,
                "a pre-#3464 reader must refuse iff the boundary-listener or config-distribution latch is set"
            );
            let pre_config =
                serde_json::from_str::<PreConfigDistributionControlFrame>(control_line);
            assert_eq!(
                pre_config.is_err(),
                config,
                "a pre-#3606 reader must refuse iff a configuration revision is held"
            );
            let restored = read_streaming_engine_snapshot(&path).expect("this build reads it");
            assert_eq!(restored.state.start_dispatch_ack_latched, start_ack);
            assert_eq!(restored.state.fanout_continuations_latched, fanout);
            assert_eq!(restored.state.adhoc_script_tools_latched, script);
            assert_eq!(restored.state.fanout_teardown_latched, teardown);
            assert_eq!(
                restored.state.boundary_canceling_listeners_latched,
                boundary
            );
            assert_eq!(restored.state.config_distribution_required(), config);
            assert_eq!(restored.state.enforcement_policy_required(), policy);
            assert_eq!(restored.state.enforcement_policy_fenced, fenced);
            assert_eq!(restored.state.identity_revision_required(), revision);
            assert_eq!(restored.state.instances.len(), 3);
            // #3455: a format-8 snapshot keyed `policy_control` (written by a
            // release before `enforcement_control` superseded it) must still
            // restore its policy through the production streaming reader.
            if policy && control_frame_key(&restored.state) != "policy_control" {
                let key = format!("\"{}\":", control_frame_key(&restored.state));
                assert!(control_line.contains(&key), "frame keyed by {key}");
                let legacy_line = control_line.replacen(&key, "\"policy_control\":", 1);
                let legacy_text = text.replacen(control_line, &legacy_line, 1);
                assert_ne!(legacy_text, text, "the legacy key was substituted");
                let legacy_path = tmp_path(&format!(
                    "legacy-policy-{start_ack}-{fanout}-{revision}-{script}-{teardown}-{boundary}-{fenced}-{config}"
                ));
                std::fs::write(&legacy_path, legacy_text).expect("write legacy");
                let legacy = read_streaming_engine_snapshot(&legacy_path)
                    .expect("this build reads the legacy policy_control key");
                assert!(legacy.state.enforcement_policy_required());
                assert!(legacy.state.identity.enforcement.authorizations_enabled);
                assert_eq!(legacy.state.instances.len(), 3);
                let _ = std::fs::remove_file(&legacy_path);
            }
            let _ = std::fs::remove_file(&path);
        }
    }

    /// #3698: a partition that staged a scope teardown writes its control
    /// frame under `scope_teardown_stages_control`, which a pre-#3698
    /// reader (the #3606 frame shape) refuses, while one that did not stays
    /// readable by it; this build restores both with the latch.
    #[test]
    fn a_staged_scope_teardown_fences_pre_3698_readers() {
        /// Byte-for-byte the pre-#3698 (#3606) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreScopeTeardownStagesControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control",
                alias = "teardown_control",
                alias = "enforcement_control",
                alias = "boundary_listeners_control",
                alias = "config_distribution_control"
            )]
            control: EngineSnapshot,
        }
        for (staged, config) in [(false, false), (false, true), (true, false), (true, true)] {
            let engine = engine_with_instances(3);
            let (control, instances) =
                Engine::decompose_state_for_streaming(engine.state().clone());
            let mut snap = control_snapshot(&control, &engine);
            snap.state.scope_teardown_staged = staged;
            if config {
                snap.state.cluster_variables.revision = 1;
            }
            let path = tmp_path(&format!("scope-stages-{staged}-{config}"));
            write_streaming_snapshot(StreamWrite {
                path: &path,
                header_line: &header_line(),
                covered_events: 7,
                base_id: None,
                control: snap,
                instances,
                cold: &[],
                read_cold: |_key| Err(invalid_data("no cold tier in this test")),
                resolve_spilled: |_snap| Ok(()),
                control_only: false,
            })
            .expect("streaming write");
            let text = std::fs::read_to_string(&path).expect("read back");
            let control_line = text.lines().nth(1).expect("control frame line");
            assert_eq!(
                serde_json::from_str::<PreScopeTeardownStagesControlFrame>(control_line).is_err(),
                staged,
                "a pre-#3698 reader must refuse iff a scope teardown was staged"
            );
            let restored = read_streaming_engine_snapshot(&path).expect("this build reads it");
            assert_eq!(restored.state.scope_teardown_staged, staged);
            assert_eq!(restored.state.config_distribution_required(), config);
            let _ = std::fs::remove_file(&path);
        }
    }

    /// #4052: a partition that staged a signal recipient output writes its
    /// control frame under `signal_output_staging_control`, which a pre-#3611
    /// reader (the #3698 frame shape) refuses, while one that did not stays
    /// readable by it; this build restores both with the latch.
    #[test]
    fn a_staged_signal_output_fences_pre_3611_readers() {
        /// Byte-for-byte the pre-#3611 (#3698) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreSignalOutputStagingControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control",
                alias = "teardown_control",
                alias = "enforcement_control",
                alias = "boundary_listeners_control",
                alias = "config_distribution_control",
                alias = "scope_teardown_stages_control"
            )]
            control: EngineSnapshot,
        }
        for (latched, scope) in [(false, false), (false, true), (true, false), (true, true)] {
            let engine = engine_with_instances(3);
            let (control, instances) =
                Engine::decompose_state_for_streaming(engine.state().clone());
            let mut snap = control_snapshot(&control, &engine);
            snap.state.signal_output_staging_latched = latched;
            snap.state.scope_teardown_staged = scope;
            let path = tmp_path(&format!("signal-output-staging-{latched}-{scope}"));
            write_streaming_snapshot(StreamWrite {
                path: &path,
                header_line: &header_line(),
                covered_events: 7,
                base_id: None,
                control: snap,
                instances,
                cold: &[],
                read_cold: |_key| Err(invalid_data("no cold tier in this test")),
                resolve_spilled: |_snap| Ok(()),
                control_only: false,
            })
            .expect("streaming write");
            let text = std::fs::read_to_string(&path).expect("read back");
            let control_line = text.lines().nth(1).expect("control frame line");
            assert_eq!(
                serde_json::from_str::<PreSignalOutputStagingControlFrame>(control_line).is_err(),
                latched,
                "a pre-#3611 reader must refuse iff a signal output was staged"
            );
            let restored = read_streaming_engine_snapshot(&path).expect("this build reads it");
            assert_eq!(restored.state.signal_output_staging_latched, latched);
            assert_eq!(restored.state.scope_teardown_staged, scope);
            let _ = std::fs::remove_file(&path);
        }
    }

    /// #4222: a partition that recorded the ad-hoc container outputs latch
    /// writes its control frame under `adhoc_container_outputs_control`, which
    /// a pre-#4222 reader (the #3611 frame shape) refuses, while one that did
    /// not stays readable by it; this build restores both with the latch.
    #[test]
    fn an_adhoc_container_outputs_latch_fences_pre_4222_readers() {
        /// Byte-for-byte the pre-#4222 (#3611) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreAdhocContainerOutputsControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control",
                alias = "teardown_control",
                alias = "enforcement_control",
                alias = "boundary_listeners_control",
                alias = "config_distribution_control",
                alias = "scope_teardown_stages_control",
                alias = "signal_output_staging_control"
            )]
            control: EngineSnapshot,
        }
        for (latched, staged) in [(false, false), (false, true), (true, false), (true, true)] {
            let engine = engine_with_instances(3);
            let (control, instances) =
                Engine::decompose_state_for_streaming(engine.state().clone());
            let mut snap = control_snapshot(&control, &engine);
            snap.state.adhoc_container_outputs_latched = latched;
            snap.state.signal_output_staging_latched = staged;
            let path = tmp_path(&format!("adhoc-container-outputs-{latched}-{staged}"));
            write_streaming_snapshot(StreamWrite {
                path: &path,
                header_line: &header_line(),
                covered_events: 7,
                base_id: None,
                control: snap,
                instances,
                cold: &[],
                read_cold: |_key| Err(invalid_data("no cold tier in this test")),
                resolve_spilled: |_snap| Ok(()),
                control_only: false,
            })
            .expect("streaming write");
            let text = std::fs::read_to_string(&path).expect("read back");
            let control_line = text.lines().nth(1).expect("control frame line");
            assert_eq!(
                serde_json::from_str::<PreAdhocContainerOutputsControlFrame>(control_line).is_err(),
                latched,
                "a pre-#4222 reader must refuse iff the latch is recorded"
            );
            let restored = read_streaming_engine_snapshot(&path).expect("this build reads it");
            assert_eq!(restored.state.adhoc_container_outputs_latched, latched);
            assert_eq!(restored.state.signal_output_staging_latched, staged);
            let _ = std::fs::remove_file(&path);
        }
    }

    /// #4237: a partition that activated a capability through the generic
    /// latch writes its control frame under a new key, which a pre-#4237
    /// reader (the #4222 frame shape) refuses, while one that did not stays
    /// readable by it; this build restores both with the activated set.
    #[test]
    fn a_capability_activation_latch_fences_pre_4237_readers() {
        /// Byte-for-byte the pre-#4237 (#4222) control frame shape.
        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "decode-only witness of the old reader")]
        struct PreCapabilityActivationControlFrame {
            covered_events: u64,
            #[serde(
                alias = "latched_control",
                alias = "fanout_control",
                alias = "policy_control",
                alias = "revision_control",
                alias = "script_tools_control",
                alias = "teardown_control",
                alias = "enforcement_control",
                alias = "boundary_listeners_control",
                alias = "config_distribution_control",
                alias = "scope_teardown_stages_control",
                alias = "signal_output_staging_control",
                alias = "adhoc_container_outputs_control"
            )]
            control: EngineSnapshot,
        }
        for (activated, adhoc) in [(false, false), (false, true), (true, false), (true, true)] {
            let engine = engine_with_instances(3);
            let (control, instances) =
                Engine::decompose_state_for_streaming(engine.state().clone());
            let mut snap = control_snapshot(&control, &engine);
            if activated {
                snap.state
                    .activated_capabilities
                    .insert("terminal-deadlines-v1".to_string());
            }
            snap.state.adhoc_container_outputs_latched = adhoc;
            let path = tmp_path(&format!("capability-activation-{activated}-{adhoc}"));
            write_streaming_snapshot(StreamWrite {
                path: &path,
                header_line: &header_line(),
                covered_events: 7,
                base_id: None,
                control: snap,
                instances,
                cold: &[],
                read_cold: |_key| Err(invalid_data("no cold tier in this test")),
                resolve_spilled: |_snap| Ok(()),
                control_only: false,
            })
            .expect("streaming write");
            let text = std::fs::read_to_string(&path).expect("read back");
            let control_line = text.lines().nth(1).expect("control frame line");
            assert_eq!(
                serde_json::from_str::<PreCapabilityActivationControlFrame>(control_line).is_err(),
                activated,
                "a pre-#4237 reader must refuse iff a capability is activated"
            );
            let restored = read_streaming_engine_snapshot(&path).expect("this build reads it");
            assert_eq!(
                restored
                    .state
                    .activated_capabilities
                    .contains("terminal-deadlines-v1"),
                activated
            );
            assert_eq!(restored.state.adhoc_container_outputs_latched, adhoc);
            let _ = std::fs::remove_file(&path);
        }
    }

    // #1337 red/green: a streaming snapshot must round-trip every resident
    // instance's payload WITHOUT materializing the whole set at once, and a
    // restore must rebuild an equivalent engine.
    #[test]
    fn streaming_snapshot_round_trips_all_instances() {
        let n = 200; // > STREAM_CHUNK_INSTANCES so multiple chunks are exercised.
        let engine = engine_with_instances(n);
        let expected = instance_view(&engine);

        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        assert!(
            control.instances.is_empty(),
            "control half carries no instances"
        );
        assert_eq!(instances.len(), n);
        // The control skeleton's derived job indices must be consistent with the
        // drained `jobs` map: no dangling index entries pointing at removed jobs
        // (Copilot review on #1464).
        assert!(
            control.jobs.is_empty(),
            "control half carries no per-instance jobs"
        );
        assert!(
            control.jobs_by_instance.is_empty(),
            "no jobs_by_instance entry may survive its instance's jobs"
        );
        assert!(
            control.activatable_jobs.values().all(|s| s.is_empty()),
            "no activatable index entry may point at a drained job"
        );
        assert!(
            control.activated_jobs.is_empty(),
            "no activated index entry may point at a drained job"
        );

        let path = tmp_path("roundtrip");
        write_streaming_snapshot(StreamWrite {
            path: &path,
            header_line: &header_line(),
            covered_events: 42,
            base_id: None,
            control: control_snapshot(&control, &engine),
            instances,
            cold: &[],
            read_cold: |_key| Err(invalid_data("no cold tier in this test")),
            resolve_spilled: |_snap| Ok(()),
            control_only: false,
        })
        .expect("streaming write");

        // Restore into a fresh engine, one instance at a time.
        let mut restored: Option<EngineSnapshot> = None;
        let mut restored_instances: Vec<InstanceSnapshot> = Vec::new();
        read_streaming_snapshot(
            &path,
            |control, covered| {
                assert_eq!(covered, 42);
                restored = Some(control);
            },
            |snap| restored_instances.push(snap),
        )
        .expect("streaming read");

        let mut control = restored.expect("control frame present");
        assert_eq!(restored_instances.len(), n);
        for snap in restored_instances {
            nanobpmn_engine_core::restore_instance_snapshot(&mut control.state, snap);
        }
        let rebuilt = Engine::from_snapshot(control);
        assert_eq!(instance_view(&rebuilt), expected);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1337: the whole point — a wholly off-heap (cold) instance is streamed
    // straight from the spill store and NEVER becomes resident during capture.
    #[test]
    fn streaming_snapshot_reads_cold_instances_without_residency() {
        let engine = engine_with_instances(3);
        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        // Simulate "all three instances are cold": the resident decomposition is
        // empty, and the cold keys are served by a store closure.
        let cold_keys: Vec<Key> = instances.iter().map(|s| s.instance.key).collect();
        let cold_store: BTreeMap<Key, InstanceSnapshot> =
            instances.into_iter().map(|s| (s.instance.key, s)).collect();

        // The cold set must be read LAZILY — interleaved with the stream, not
        // all up front. Record the completion order of (read, flush) by counting
        // reads that have happened by the time each chunk is written. Because
        // STREAM_CHUNK_INSTANCES (64) exceeds the 3 cold keys, a lazy reader
        // reads all 3 before the single terminal flush; the meaningful assertion
        // here is that the reads happen through `read_cold` (one at a time, on
        // demand) rather than the cold set being folded into the resident
        // decomposition up front — which the empty `instances` argument proves.
        let reads = Arc::new(AtomicUsize::new(0));
        let reads2 = Arc::clone(&reads);

        let path = tmp_path("cold");
        write_streaming_snapshot(StreamWrite {
            path: &path,
            header_line: &header_line(),
            covered_events: 7,
            base_id: None,
            control: control_snapshot(&control, &engine),
            instances: Vec::new(), // nothing resident — the cold set is NOT folded in up front
            cold: &cold_keys,
            read_cold: move |key| {
                // Each cold row is read on demand, as the stream reaches it.
                reads2.fetch_add(1, Ordering::SeqCst);
                cold_store
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| invalid_data("missing cold row"))
            },
            resolve_spilled: |_snap| Ok(()),
            control_only: false,
        })
        .expect("streaming write with cold tier");

        // Every cold row was read exactly once, through the lazy `read_cold`
        // path (never materialized into the resident set).
        assert_eq!(
            reads.load(Ordering::SeqCst),
            3,
            "each cold instance was read once, lazily, as it streamed out"
        );

        // Restore and confirm every cold instance came back.
        let mut restored: Option<EngineSnapshot> = None;
        let mut count = 0usize;
        read_streaming_snapshot(
            &path,
            |control, _| restored = Some(control),
            |_snap| count += 1,
        )
        .expect("streaming read");
        assert_eq!(count, 3, "every cold instance streamed back");
        assert!(restored.is_some());

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1337 + Copilot review on #1464: a COLD row can itself be variable-spilled
    // (spilled before it was cold-evicted). The cold streaming path must resolve
    // that spilled payload too, so the snapshot it writes is self-contained —
    // restoring it must yield the variables and a cleared `variables_spilled`
    // flag, not an empty placeholder still marked spilled.
    #[test]
    fn streaming_snapshot_resolves_spilled_cold_instances() {
        let engine = engine_with_instances(1);
        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        let mut cold_snap = instances.into_iter().next().expect("one instance");
        let key = cold_snap.instance.key;

        // Capture the real payload, then mark the cold row spilled (empty
        // placeholder variables + the spilled flag), as a cold-evicted row that
        // was variable-spilled first would look.
        let real_vars = (*cold_snap.instance.variables).clone();
        let payload = match real_vars.get("data") {
            Some(Value::Str(s)) => s.clone(),
            other => panic!("missing payload: {other:?}"),
        };
        cold_snap.instance.variables = Arc::new(BTreeMap::new());
        cold_snap.instance.variables_spilled = true;

        let cold_keys: Vec<Key> = vec![key];
        let resolved_vars = real_vars.clone();

        let path = tmp_path("cold-spilled");
        write_streaming_snapshot(StreamWrite {
            path: &path,
            header_line: &header_line(),
            covered_events: 9,
            base_id: None,
            control: control_snapshot(&control, &engine),
            instances: Vec::new(), // the instance is cold, not resident
            cold: &cold_keys,
            read_cold: move |k| {
                assert_eq!(k, key);
                Ok(cold_snap.clone())
            },
            // The writer must call this for the spilled cold row and rehydrate it.
            resolve_spilled: move |snap| {
                snap.instance.variables = Arc::new(resolved_vars.clone());
                snap.instance.variables_spilled = false;
                Ok(())
            },
            control_only: false,
        })
        .expect("streaming write of a spilled cold instance");

        // Restore: the single instance must come back with its variables present
        // and the spilled flag cleared (a self-contained snapshot).
        let mut restored_instances: Vec<InstanceSnapshot> = Vec::new();
        read_streaming_snapshot(
            &path,
            |_control, _covered| {},
            |snap| restored_instances.push(snap),
        )
        .expect("streaming read");

        assert_eq!(restored_instances.len(), 1);
        let snap = &restored_instances[0];
        assert!(!snap.instance.variables_spilled, "spilled flag cleared");
        match snap.instance.variables.get("data") {
            Some(Value::Str(s)) => assert_eq!(*s, payload),
            other => panic!("restored cold instance missing payload: {other:?}"),
        }

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1337 fail-closed: a torn stream (no terminal frame) must be rejected, not
    // silently restored as a prefix of the instances.
    #[test]
    fn streaming_snapshot_rejects_a_truncated_stream() {
        let engine = engine_with_instances(5);
        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        let path = tmp_path("truncated");
        write_streaming_snapshot(StreamWrite {
            path: &path,
            header_line: &header_line(),
            covered_events: 1,
            base_id: None,
            control: control_snapshot(&control, &engine),
            instances,
            cold: &[],
            read_cold: |_key| Err(invalid_data("no cold tier")),
            resolve_spilled: |_snap| Ok(()),
            control_only: false,
        })
        .expect("write");

        // Truncate away the terminal frame: drop the last non-empty line.
        let bytes = std::fs::read(&path).unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let mut lines: Vec<&str> = text.lines().collect();
        // Remove trailing empty + the terminal frame line.
        while matches!(lines.last(), Some(l) if l.is_empty()) {
            lines.pop();
        }
        lines.pop(); // drop the terminal {"instances":[],"end":true}
        let truncated = lines.join("\n") + "\n";
        std::fs::write(&path, truncated).unwrap();

        let mut count = 0usize;
        let result = read_streaming_snapshot(&path, |_c, _cov| {}, |_s| count += 1);
        assert!(
            result.is_err(),
            "a truncated stream must fail closed, not restore a prefix"
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// Builds the `EngineSnapshot` control value from a decomposed control state
    /// plus the originating engine's scalar metadata.
    fn control_snapshot(control: &State, engine: &Engine) -> EngineSnapshot {
        let full = engine.snapshot();
        EngineSnapshot {
            state: control.clone(),
            partition_id: full.partition_id,
            next_local: full.next_local,
            num_partitions: full.num_partitions,
            now: full.now,
            start_dispatch_rr: full.start_dispatch_rr,
            raft_applied: full.raft_applied,
        }
    }

    // #1464 review (legacy/upgrade compat, the #1065 replay class): a snapshot
    // written by a build PREDATING the chunked sidecar framing is ONE headerless
    // `EngineSnapshot` JSON value (no envelope header line, no control/chunk
    // frames). The reader must detect that legacy shape and restore it — not
    // mistake its first line for a header and fail with "no control frame",
    // which would break boot recovery / install of a durable pre-upgrade
    // snapshot. Red-first: this fails before the legacy fallback was added.
    #[test]
    fn streaming_snapshot_reads_a_legacy_headerless_snapshot() {
        let engine = engine_with_instances(4);
        let expected = instance_view(&engine);

        // Serialize the WHOLE snapshot as one bare JSON value — the pre-#1337
        // on-disk layout (headerless, unframed). This is exactly what
        // `serde_json::from_reader` used to decode.
        let legacy = engine.snapshot();
        let body = serde_json::to_string(&legacy).expect("serialize legacy snapshot");
        assert!(
            !body.trim_start().starts_with("{\"format_version\""),
            "legacy body must NOT carry an envelope header"
        );
        let path = tmp_path("legacy-headerless");
        std::fs::write(&path, body).unwrap();

        // The streaming reader must restore the legacy file transparently.
        let rebuilt_snapshot =
            read_streaming_engine_snapshot(&path).expect("legacy headerless snapshot must restore");
        let rebuilt = Engine::from_snapshot(rebuilt_snapshot);
        assert_eq!(
            instance_view(&rebuilt),
            expected,
            "a legacy headerless snapshot restores every instance"
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// #2004 deferred item 2: Raft boot / snapshot install read through
    /// [`read_streaming_engine_snapshot_from`], headerless legacy files
    /// included, so an in-flight legacy event-gateway race (here a pre-#1676
    /// one, with no `races` field) is refused there with the typed error.
    #[test]
    fn streaming_reader_refuses_a_legacy_event_gateway_race() {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(
                ProcessBuilder::new("evt")
                    .start_event("start")
                    .event_based_gateway("gw")
                    .message_intermediate_catch_event("onM1", "M1", "=\"k\"")
                    .message_intermediate_catch_event("onM2", "M2", "=\"k\"")
                    .end_event("end")
                    .connect("start", "gw")
                    .connect("gw", "onM1")
                    .connect("gw", "onM2")
                    .connect("onM1", "end")
                    .connect("onM2", "end")
                    .build()
                    .unwrap(),
            ))
            .unwrap();
        let key = engine
            .apply_command(Command::create_instance("evt"))
            .unwrap()
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap();
        let waiting = serde_json::to_vec(&engine.snapshot()).unwrap();
        assert!(read_streaming_engine_snapshot_from(&waiting[..]).is_ok());

        let mut legacy = engine.snapshot();
        let instance = legacy.state.instances.get_mut(&key).unwrap();
        instance.active.clear();
        instance.gateway_subscriptions.clear();
        instance.active.insert(9101, "onM1".to_string());
        instance.active.insert(9102, "onM2".to_string());
        instance.races.insert(9101, 9100);
        instance.races.insert(9102, 9100);
        // Before the `event-gateway-runtime-v1` latch (#2004) the legacy
        // runtime owns the race: it loads.
        legacy.state.event_gateway_runtime_latched = false;
        let pre_latch = serde_json::to_vec(&legacy).unwrap();
        assert!(read_streaming_engine_snapshot_from(&pre_latch[..]).is_ok());
        legacy.state.event_gateway_runtime_latched = true;
        let body = serde_json::to_vec(&legacy).unwrap();
        let err = read_streaming_engine_snapshot_from(&body[..]).expect_err("legacy race");
        match err
            .get_ref()
            .and_then(|e| e.downcast_ref::<crate::seglog::SnapshotLoadError>())
        {
            Some(crate::seglog::SnapshotLoadError::LegacyEventGatewayRace { instance_keys }) => {
                assert_eq!(instance_keys, &vec![key]);
            }
            other => panic!("expected LegacyEventGatewayRace, got {other:?}"),
        }
    }

    // #1464 review (fail-closed spill resolution): when the authoritative var
    // store has NO row for a spilled instance but a LEGACY spill row still exists
    // (an unmigrated lean-over-legacy transition), the streaming writer must FAIL
    // CLOSED rather than seal the potentially-stale legacy payload into a
    // self-contained snapshot — mirroring `Journal::peek_spilled_variables`,
    // which refuses exactly this state. Red-first: the writer previously fell
    // back to the legacy row and cleared the spilled flag.
    #[test]
    fn streaming_writer_rejects_a_stale_legacy_spill_row() {
        let engine = engine_with_instances(1);
        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        let mut snap = instances.into_iter().next().expect("one instance");
        let key = snap.instance.key;

        // Mark the resident instance variable-spilled (empty placeholder + flag).
        let stale_vars = (*snap.instance.variables).clone();
        snap.instance.variables = Arc::new(BTreeMap::new());
        snap.instance.variables_spilled = true;

        // Stores: a lean var store with NO row for `key`, and a legacy spill
        // store that STILL has a (stale) row. The production
        // `write_streaming_snapshot_from_stores` resolve_spilled must refuse
        // this, not seal the stale row.
        let varstore = Arc::new(VarStore::open(None).expect("var store"));
        let spill = Arc::new(VarSpillStore::open(None).expect("spill store"));
        spill.put(key, &stale_vars).expect("seed legacy spill row");

        let path = tmp_path("stale-legacy-spill");
        let result = write_streaming_snapshot_from_stores(
            &path,
            &header_line(),
            7,
            None,
            StreamingCapture::split(control_snapshot(&control, &engine), vec![snap]),
            &[],
            SpillStores {
                cold: None,
                spill: Some(spill),
                varstore: Some(varstore),
                legacy: None,
                absences: None,
                pins: Vec::new(),
                varstore_pin: None,
                revalidate: None,
            },
            false,
            &mut || Ok(()),
        );
        assert!(
            result.is_err(),
            "a var-store miss with a surviving legacy spill row must fail closed, \
             not seal a stale payload"
        );
        // Fail-closed also means the partial snapshot is removed, never sealed.
        assert!(
            !path.exists(),
            "the rejected snapshot's partial file must be removed"
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1574 review: with a lean var store wired but the legacy SPILL store
    // absent, a var-store miss for a spilled instance must consult the COLD tier
    // (spill-or-cold, like `Journal::peek_spilled_variables`) before declaring a
    // definitive absence. A cold-shed instance's payload lives in its cold row,
    // so a cold-only configuration must not record an orphan / must fail closed.
    #[test]
    fn streaming_writer_checks_the_cold_tier_before_declaring_a_loss() {
        let engine = engine_with_instances(1);
        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        let mut snap = instances.into_iter().next().expect("one instance");
        let key = snap.instance.key;

        // Mark the resident instance variable-spilled (empty placeholder + flag).
        snap.instance.variables = Arc::new(BTreeMap::new());
        snap.instance.variables_spilled = true;

        // Stores: a lean var store with NO row for `key`, NO legacy spill store,
        // and a COLD store that DOES hold the instance's row (payload inline).
        let varstore = Arc::new(VarStore::open(None).expect("var store"));
        let cold = Arc::new(VarSpillStore::open(None).expect("cold store"));
        cold.put_cold(key, &snap).expect("seed cold row");
        let absences = crate::journal::OrphanInbox::default();

        let path = tmp_path("cold-tier-1574");
        let result = write_streaming_snapshot_from_stores(
            &path,
            &header_line(),
            7,
            None,
            StreamingCapture::split(control_snapshot(&control, &engine), vec![snap]),
            &[],
            SpillStores {
                cold: None,
                spill: None,
                varstore: Some(varstore),
                legacy: Some(cold),
                absences: Some(absences.clone()),
                pins: Vec::new(),
                varstore_pin: None,
                revalidate: None,
            },
            false,
            &mut || Ok(()),
        );
        assert!(
            result.is_err(),
            "a var-store miss with a surviving cold row must fail closed, not seal"
        );
        // Crucially the cold row's presence means NO definitive absence is
        // recorded — the payload is recoverable, so it must not be quarantined.
        assert!(
            !absences.contains(key),
            "no orphan recorded while the cold tier holds the payload"
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1885: a capture pins the off-heap rows it references, but a captured
    // instance can be rehydrated, mutated and RE-SPILLED (`put_cold` / `put`)
    // before the off-thread writer reads its row. The snapshot must still
    // serialize the row AS OF THE CAPTURE — never the newer row, which would
    // pair newer instance data with the capture's older applied index. Covers
    // both the cold tier and the variable-spill tier, deterministically:
    // capture → mutate → re-spill → serialize.
    #[test]
    fn streaming_snapshot_reads_rows_as_of_capture_despite_respill() {
        let engine = engine_with_instances(2);
        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        let mut it = instances.into_iter();
        let cold_snap = it.next().expect("cold instance");
        let mut spilled_snap = it.next().expect("spilled instance");
        let cold_key = cold_snap.instance.key;
        let spilled_key = spilled_snap.instance.key;
        let captured = |key: Key| -> String {
            let snap = if key == cold_key {
                &cold_snap
            } else {
                &spilled_snap
            };
            match snap.instance.variables.get("data") {
                Some(Value::Str(s)) => s.clone(),
                other => panic!("missing payload: {other:?}"),
            }
        };
        let (cold_payload, spilled_payload) = (captured(cold_key), captured(spilled_key));

        // One shared store, as in production: the cold row and the spill row.
        let store = Arc::new(VarSpillStore::open(None).expect("store"));
        store.put_cold(cold_key, &cold_snap).expect("seed cold row");
        store
            .put(spilled_key, &spilled_snap.instance.variables)
            .expect("seed spill row");
        spilled_snap.instance.variables = Arc::new(BTreeMap::new());
        spilled_snap.instance.variables_spilled = true;

        // Capture: the pin is taken with the routing keys / spilled flags.
        let pins = vec![store.pin_rows([cold_key, spilled_key])];

        // Mutate + re-spill both rows after the capture, before the write.
        let mut newer_cold = cold_snap.clone();
        let mut vars = (*newer_cold.instance.variables).clone();
        vars.insert("data".to_string(), Value::Str("NEWER-cold".to_string()));
        newer_cold.instance.variables = Arc::new(vars);
        store
            .put_cold(cold_key, &newer_cold)
            .expect("re-spill cold");
        let mut newer_vars = BTreeMap::new();
        newer_vars.insert("data".to_string(), Value::Str("NEWER-spill".to_string()));
        store.put(spilled_key, &newer_vars).expect("re-spill vars");

        let path = tmp_path("respill-1885");
        write_streaming_snapshot_from_stores(
            &path,
            &header_line(),
            7,
            None,
            StreamingCapture::split(control_snapshot(&control, &engine), vec![spilled_snap]),
            &[cold_key],
            SpillStores {
                cold: Some(Arc::clone(&store)),
                spill: Some(Arc::clone(&store)),
                varstore: None,
                legacy: None,
                absences: None,
                pins,
                varstore_pin: None,
                revalidate: None,
            },
            false,
            &mut || Ok(()),
        )
        .expect("streaming write");

        let mut restored: BTreeMap<Key, String> = BTreeMap::new();
        read_streaming_snapshot(
            &path,
            |_control, _covered| {},
            |snap| {
                let data = match snap.instance.variables.get("data") {
                    Some(Value::Str(s)) => s.clone(),
                    other => panic!("restored instance missing payload: {other:?}"),
                };
                restored.insert(snap.instance.key, data);
            },
        )
        .expect("streaming read");
        assert_eq!(
            restored.get(&cold_key),
            Some(&cold_payload),
            "cold row must serialize as of the capture, not the re-spilled row"
        );
        assert_eq!(
            restored.get(&spilled_key),
            Some(&spilled_payload),
            "spill row must serialize as of the capture, not the re-spilled row"
        );

        // The pin (owned by the write) is released: the live rows are the newer
        // ones and the side table no longer shadows them.
        let live = store.try_get(spilled_key).expect("read").expect("row");
        assert_eq!(
            live.get("data"),
            Some(&Value::Str("NEWER-spill".to_string()))
        );
        let live_cold = store.try_get_cold(cold_key).expect("read").expect("row");
        assert_eq!(
            live_cold.instance.variables.get("data"),
            Some(&Value::Str("NEWER-cold".to_string()))
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    // #1893: the lean-mode counterpart of #1885. In lean mode the streaming
    // capture must also hold the authoritative `VarStore` stable: a captured
    // variable-spilled instance that is rehydrated, mutated and RE-SPILLED
    // (`put_current`) — or whose payload a checkpoint rewrites — before the
    // off-thread writer resolves it must still serialize AS OF THE CAPTURE.
    // Deterministic: capture → mutate + re-spill → serialize.
    #[test]
    fn lean_streaming_snapshot_reads_varstore_as_of_capture_despite_respill() {
        let engine = engine_with_instances(1);
        let (control, instances) = Engine::decompose_state_for_streaming(engine.state().clone());
        let mut snap = instances.into_iter().next().expect("one instance");
        let key = snap.instance.key;
        let captured_payload = match snap.instance.variables.get("data") {
            Some(Value::Str(s)) => s.clone(),
            other => panic!("missing payload: {other:?}"),
        };

        // Lean spill: the payload goes to the authoritative store's pending log.
        let varstore = Arc::new(VarStore::open(None).expect("var store"));
        varstore
            .put_current(0, key, &snap.instance.variables)
            .expect("spill to var store");
        snap.instance.variables = Arc::new(BTreeMap::new());
        snap.instance.variables_spilled = true;

        // Capture: the view is taken with the spilled flags.
        let varstore_pin = Some(varstore.pin_view([key]));

        // Mutate + re-spill after the capture, then a checkpoint rewrites the
        // authoritative row too — before the write.
        let mut newer = BTreeMap::new();
        newer.insert("data".to_string(), Value::Str("NEWER-lean".to_string()));
        varstore.put_current(0, key, &newer).expect("re-spill");
        varstore.mark_capture(0).expect("mark");
        varstore
            .checkpoint(0, 9, &[(key, &newer)], &[])
            .expect("checkpoint");

        let path = tmp_path("respill-1893");
        write_streaming_snapshot_from_stores(
            &path,
            &header_line(),
            7,
            None,
            StreamingCapture::split(control_snapshot(&control, &engine), vec![snap]),
            &[],
            SpillStores {
                cold: None,
                spill: None,
                varstore: Some(Arc::clone(&varstore)),
                legacy: None,
                absences: None,
                pins: Vec::new(),
                varstore_pin,
                revalidate: None,
            },
            false,
            &mut || Ok(()),
        )
        .expect("streaming write");

        let mut restored: BTreeMap<Key, String> = BTreeMap::new();
        read_streaming_snapshot(
            &path,
            |_control, _covered| {},
            |snap| {
                let data = match snap.instance.variables.get("data") {
                    Some(Value::Str(s)) => s.clone(),
                    other => panic!("restored instance missing payload: {other:?}"),
                };
                restored.insert(snap.instance.key, data);
            },
        )
        .expect("streaming read");
        assert_eq!(
            restored.get(&key),
            Some(&captured_payload),
            "lean payload must serialize as of the capture, not the re-spilled row"
        );

        // The view (owned by the write) is released: the live payload is newer.
        let live = varstore.try_get(key).expect("read").expect("row");
        assert_eq!(
            live.get("data"),
            Some(&Value::Str("NEWER-lean".to_string()))
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    /// A chunked snapshot with the given header version whose control frame
    /// carries `engine` under `key` (#4158).
    fn framed_snapshot(format_version: u64, key: &str, control: &str) -> Vec<u8> {
        format!(
            "{{\"format_version\":{format_version},\"incarnation\":1,\"engine_fingerprint\":\"t\"}}\n\
             {{\"covered_events\":0,\"{key}\":{control}}}\n\
             {{\"instances\":[],\"end\":true}}\n"
        )
        .into_bytes()
    }

    fn empty_engine_json() -> String {
        serde_json::to_string(&Engine::new().snapshot()).unwrap()
    }

    /// Every key in `KNOWN_CONTROL_FRAME_KEYS` is one the control frame really
    /// decodes, so the list cannot drift from the serde aliases (#4158).
    #[test]
    fn known_control_frame_keys_all_decode() {
        let engine = empty_engine_json();
        let current = u64::from(nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION);
        for key in KNOWN_CONTROL_FRAME_KEYS {
            let bytes = framed_snapshot(current, key, &engine);
            read_streaming_engine_snapshot_from(&bytes[..])
                .unwrap_or_else(|e| panic!("control key {key} must decode: {e}"));
        }
    }

    /// #4158: a snapshot whose header declares a newer format is refused with
    /// the downgrade message BEFORE its payload is decoded.
    #[test]
    fn newer_header_version_is_refused_before_decoding() {
        let newer = u64::from(nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION) + 1;
        let bytes = framed_snapshot(newer, "future_control", "{\"unknown\":true}");
        let err = read_streaming_engine_snapshot_from(&bytes[..])
            .unwrap_err()
            .to_string();
        assert!(err.contains("may be data from a newer release"), "{err}");
        assert!(err.contains("downgrading is not supported"), "{err}");
        assert!(err.contains(&format!("format version {newer}")), "{err}");
        assert!(!err.contains("missing field"), "{err}");
    }

    /// #4158: a control frame keyed by a control key this build does not know
    /// is reported as possibly newer-release data, keeping the decode error.
    #[test]
    fn unknown_control_key_reports_newer_release_and_keeps_decode_error() {
        let current = u64::from(nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION);
        let bytes = framed_snapshot(current, "future_control", &empty_engine_json());
        let err = read_streaming_engine_snapshot_from(&bytes[..])
            .unwrap_err()
            .to_string();
        assert!(err.contains("may be data from a newer release"), "{err}");
        assert!(err.contains("downgrading is not supported"), "{err}");
        assert!(err.contains("missing field `control`"), "{err}");
    }

    /// #4158: real corruption under a known key is not dressed up as a
    /// downgrade: the raw decode error is reported.
    #[test]
    fn corrupt_known_control_frame_is_not_reported_as_newer_release() {
        let current = u64::from(nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION);
        let bytes = framed_snapshot(current, "control", "42");
        let err = read_streaming_engine_snapshot_from(&bytes[..])
            .unwrap_err()
            .to_string();
        assert!(!err.contains("newer release"), "{err}");
        assert!(err.contains("invalid type"), "{err}");
    }
}
