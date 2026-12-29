//! The durable form of a leader-durable self-promotion on disk (#4684): how
//! a survivor that takes a partition over keeps it across its own restart.
//!
//! A promotion forms a fresh lineage in the member directory `raft/p<N>`:
//!
//! 1. [`begin`] records the intent (`p<N>.forming.json`) and moves the old
//!    directory aside (`p<N>.superseded`).
//! 2. The new group is built in the empty directory. It accepts no write.
//! 3. [`commit`] stamps the directory (`lineage.json`, the promotion epoch)
//!    once a snapshot of its baseline is durable, then removes what step 1
//!    kept. Only now are writes accepted and the other replicas told, which
//!    makes them replace their copies.
//!
//! [`inspect`] settles whatever a crash left behind: a stamped directory is
//! the partition's lineage, an unstamped one is discarded.

use std::io::{Error, ErrorKind, Result};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::lineage_gate::History;
use crate::promoted_lineage::{
    remove_dir_if_present, remove_file_if_present, sync_dir_if_present, write_atomic,
};

/// `lineage.json` inside a member directory: the promotion epoch of the log
/// beside it. A directory without one holds the partition's first lineage.
#[derive(Serialize, Deserialize)]
struct Stamp {
    epoch: u64,
}

/// `p<N>.forming.json`: a promotion in progress and the history it started
/// from.
#[derive(Serialize, Deserialize)]
struct Intent {
    epoch: u64,
    from: History,
}

/// What a member directory is good for at boot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalKind {
    /// The partition's first lineage (or nothing at all).
    Original,
    /// A stamped lineage: resumable by any member, owner or not.
    Stamped,
    /// The owner crashed while forming a lineage: its engine journal holds
    /// the history, so it forms the lineage again.
    Forming,
}

/// This node's copy of one partition on disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LocalLineage {
    pub(crate) history: History,
    pub(crate) kind: LocalKind,
}

fn sibling(dir: &Path, suffix: &str) -> PathBuf {
    let mut name = dir.file_name().unwrap_or_default().to_os_string();
    name.push(suffix);
    dir.with_file_name(name)
}

fn superseded_dir(dir: &Path) -> PathBuf {
    sibling(dir, ".superseded")
}

fn intent_path(dir: &Path) -> PathBuf {
    sibling(dir, ".forming.json")
}

/// `p<N>.keep.json`: the copy in the directory must outlive its replacement.
/// Its epoch names the archive.
fn keep_path(dir: &Path) -> PathBuf {
    sibling(dir, ".keep.json")
}

fn stamp_path(dir: &Path) -> PathBuf {
    dir.join("lineage.json")
}

fn sync_parent(dir: &Path) -> Result<()> {
    dir.parent().map_or(Ok(()), sync_dir_if_present)
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| Error::new(ErrorKind::InvalidData, format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// The promotion epoch `dir` is stamped with.
pub(crate) fn stamped_epoch(dir: &Path) -> Result<Option<u64>> {
    Ok(read_json::<Stamp>(&stamp_path(dir))?.map(|s| s.epoch))
}

/// Durably records that the log in `dir` belongs to promotion `epoch`. Never
/// lowers a stamp: one log only ever moves to newer epochs, and a new lineage
/// starts in an empty directory.
pub(crate) fn stamp(dir: &Path, epoch: u64) -> Result<()> {
    let epoch = stamped_epoch(dir)?.map_or(epoch, |seen| seen.max(epoch));
    let bytes = serde_json::to_vec(&Stamp { epoch }).map_err(Error::other)?;
    write_atomic(&stamp_path(dir), &bytes)
}

/// Withdraws the stamp of a lineage a newer one replaced, so this node no
/// longer resumes it after a restart.
pub(crate) fn unstamp(dir: &Path) -> Result<()> {
    remove_file_if_present(&stamp_path(dir))?;
    sync_dir_if_present(dir)
}

/// Step 1: makes `dir` free for the lineage of `epoch`, keeping what it held.
/// `from` is the history the promotion carries over. Safe to repeat.
pub(crate) fn begin(dir: &Path, epoch: u64, from: History) -> Result<()> {
    if let Some(parent) = dir.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let kept = superseded_dir(dir);
    if stamped_epoch(dir)?.is_some() {
        // A committed promotion whose cleanup was cut short.
        remove_dir_if_present(&kept)?;
    }
    let intent = serde_json::to_vec(&Intent { epoch, from }).map_err(Error::other)?;
    write_atomic(&intent_path(dir), &intent)?;
    if kept.try_exists()? {
        // An earlier attempt never committed: only `kept` holds history.
        remove_dir_if_present(dir)?;
    } else if dir.try_exists()? {
        std::fs::rename(dir, &kept)?;
    } else {
        // `kept` existing is what says "`dir` is the new lineage".
        std::fs::create_dir(&kept)?;
    }
    sync_parent(dir)
}

/// Step 3: the lineage in `dir` is complete and durable from here on.
pub(crate) fn commit(dir: &Path, epoch: u64) -> Result<()> {
    stamp(dir, epoch)?;
    sync_parent(dir)?;
    forget_attempt(dir)?;
    forget_keep(dir)
}

fn forget_keep(dir: &Path) -> Result<()> {
    remove_file_if_present(&keep_path(dir))?;
    sync_parent(dir)
}

/// Durably records that the copy in `dir`, of lineage `epoch`, is to be set
/// aside, never deleted. Write it before anything that lets boot discard the
/// directory: whoever discards it then finishes the archival
/// ([`discard_or_keep`]).
pub(crate) fn keep_on_discard(dir: &Path, epoch: u64) -> Result<()> {
    let bytes = serde_json::to_vec(&Stamp { epoch }).map_err(Error::other)?;
    write_atomic(&keep_path(dir), &bytes)
}

/// Discards the superseded log in `dir`, unless [`keep_on_discard`] asked for
/// it to be set aside.
pub(crate) fn discard_or_keep(dir: &Path) -> Result<()> {
    if let Some(keep) = read_json::<Stamp>(&keep_path(dir))? {
        if let Some(kept) = set_aside(dir, keep.epoch)? {
            tracing::error!(
                "leader-durable: this node's superseded copy reached further than the lineage \
                 that replaced it; it is kept in {} (#4684)",
                kept.display()
            );
        }
        return Ok(());
    }
    remove_dir_if_present(dir)?;
    sync_parent(dir)
}

fn forget_attempt(dir: &Path) -> Result<()> {
    remove_dir_if_present(&superseded_dir(dir))?;
    remove_file_if_present(&intent_path(dir))?;
    sync_parent(dir)
}

/// Removes `dir` and anything a promotion kept beside it: a live leader's
/// lineage replaces them all.
pub(crate) fn discard(dir: &Path) -> Result<()> {
    remove_dir_if_present(dir)?;
    sync_parent(dir)?;
    forget_attempt(dir)?;
    // Last: a crash before this leaves an empty directory to set aside.
    forget_keep(dir)
}

/// Moves a resumable lineage aside for the operator, because another node
/// already leads a different one. Returns where it went, `None` when there
/// was nothing to keep. While a promotion is still forming, the directory it
/// moved aside holds the history, not `dir`.
pub(crate) fn set_aside(dir: &Path, epoch: u64) -> Result<Option<PathBuf>> {
    let kept = superseded_dir(dir);
    let forming = stamped_epoch(dir)?.is_none() && kept.try_exists()?;
    let source = if forming { kept.as_path() } else { dir };
    if !source.try_exists()? {
        discard(dir)?;
        return Ok(None);
    }
    let mut n = 0u32;
    let target = loop {
        let candidate = sibling(dir, &format!(".diverged-{epoch}-{n}"));
        if !candidate.try_exists()? {
            break candidate;
        }
        n += 1;
    };
    std::fs::rename(source, &target)?;
    sync_parent(dir)?;
    discard(dir)?;
    Ok(Some(target))
}

fn tip(dir: &Path, epoch: u64) -> Result<History> {
    Ok(
        crate::raft::durable_log_tip(dir)?.map_or(History::default(), |id| History {
            epoch,
            term: id.leader_id.term,
            entries: id.index.saturating_add(1),
        }),
    )
}

/// Settles what a crash left of a promotion and reports what this node holds.
/// Run once at boot, before `dir` is hosted.
///
/// `owned`: the owner's engine has its own journal, which is ahead of the
/// directory a promotion moved aside, so it forms the lineage again. Any
/// other member's engine was in memory: it goes back to the old directory.
pub(crate) fn inspect(dir: &Path, owned: bool) -> Result<LocalLineage> {
    if stamped_epoch(dir)?.is_none()
        && let Some(intent) = read_json::<Intent>(&intent_path(dir))?
    {
        if owned && intent.from.entries > 0 {
            return Ok(LocalLineage {
                history: intent.from,
                kind: LocalKind::Forming,
            });
        }
        let kept = superseded_dir(dir);
        if kept.try_exists()? {
            remove_dir_if_present(dir)?;
            std::fs::rename(&kept, dir)?;
            sync_parent(dir)?;
        }
    }
    forget_attempt(dir)?;
    Ok(match stamped_epoch(dir)? {
        Some(epoch) => LocalLineage {
            history: tip(dir, epoch)?,
            kind: LocalKind::Stamped,
        },
        None => LocalLineage {
            history: tip(dir, 0)?,
            kind: LocalKind::Original,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn history(epoch: u64, entries: u64) -> History {
        History {
            epoch,
            term: 1,
            entries,
        }
    }

    fn dir_with(root: &Path, content: &str) -> PathBuf {
        let dir = root.join("raft").join("p0");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("content"), content).unwrap();
        dir
    }

    fn content(dir: &Path) -> Option<String> {
        std::fs::read_to_string(dir.join("content")).ok()
    }

    fn assert_no_leftovers(dir: &Path) {
        assert!(!superseded_dir(dir).exists());
        assert!(!intent_path(dir).exists());
    }

    #[test]
    fn a_committed_lineage_replaces_the_old_directory() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        begin(&dir, 3, history(0, 9)).unwrap();
        assert!(!dir.exists(), "the new lineage starts empty");
        dir_with(root.path(), "new");
        commit(&dir, 3).unwrap();
        assert_no_leftovers(&dir);
        let found = inspect(&dir, false).unwrap();
        assert_eq!(found.kind, LocalKind::Stamped);
        assert_eq!(content(&dir).as_deref(), Some("new"));
    }

    #[test]
    fn a_crash_before_the_stamp_restores_the_old_directory() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        stamp(&dir, 2).unwrap();
        begin(&dir, 3, history(2, 9)).unwrap();
        dir_with(root.path(), "partial");
        // A second attempt in the same process keeps the original too.
        begin(&dir, 4, history(2, 9)).unwrap();
        dir_with(root.path(), "partial again");
        let found = inspect(&dir, false).unwrap();
        assert_eq!(found.kind, LocalKind::Stamped);
        assert_eq!(content(&dir).as_deref(), Some("old"));
        assert_no_leftovers(&dir);
    }

    #[test]
    fn a_crash_before_the_old_directory_moved_keeps_it() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        let intent = serde_json::to_vec(&Intent {
            epoch: 3,
            from: history(0, 9),
        })
        .unwrap();
        write_atomic(&intent_path(&dir), &intent).unwrap();
        inspect(&dir, false).unwrap();
        assert_eq!(content(&dir).as_deref(), Some("old"));
        assert_no_leftovers(&dir);
    }

    #[test]
    fn a_crash_between_the_stamp_and_the_cleanup_keeps_the_new_lineage() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        begin(&dir, 3, history(0, 9)).unwrap();
        dir_with(root.path(), "new");
        stamp(&dir, 3).unwrap();
        assert_eq!(inspect(&dir, true).unwrap().kind, LocalKind::Stamped);
        assert_eq!(content(&dir).as_deref(), Some("new"));
        assert_no_leftovers(&dir);
    }

    #[test]
    fn a_first_lineage_that_never_committed_leaves_nothing() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("raft").join("p0");
        begin(&dir, 1, history(0, 9)).unwrap();
        dir_with(root.path(), "partial");
        let found = inspect(&dir, false).unwrap();
        assert_eq!(found.kind, LocalKind::Original);
        assert_eq!(found.history, History::default());
        assert_eq!(content(&dir), None);
    }

    #[test]
    fn an_owner_forms_an_interrupted_lineage_again_from_its_journal() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        begin(&dir, 3, history(2, 9)).unwrap();
        let found = inspect(&dir, true).unwrap();
        assert_eq!(found.kind, LocalKind::Forming);
        assert_eq!(found.history, history(2, 9));
    }

    /// #4773 review: a hand-off reserved at a higher epoch than it was
    /// offered must not fall back to the offer when its receiver is rebuilt.
    #[test]
    fn a_stamp_is_never_lowered() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "log");
        stamp(&dir, 11).unwrap();
        stamp(&dir, 2).unwrap();
        assert_eq!(stamped_epoch(&dir).unwrap(), Some(11));
    }

    /// #4773 review: the copy of an interrupted promotion is what it moved
    /// aside, and nothing of the attempt is left to be formed again.
    #[test]
    fn setting_a_forming_lineage_aside_keeps_the_old_directory() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        begin(&dir, 3, history(2, 9)).unwrap();
        dir_with(root.path(), "partial");
        let kept = set_aside(&dir, 2).unwrap().expect("a copy");
        assert_eq!(content(&kept).as_deref(), Some("old"));
        assert_no_leftovers(&dir);
        let left = inspect(&dir, true).unwrap();
        assert_eq!(
            (left.kind, left.history),
            (LocalKind::Original, History::default())
        );
        assert_eq!(set_aside(&dir, 2).unwrap(), None, "nothing left to keep");
    }

    /// #4773 review: a copy marked to be kept is archived by whoever discards
    /// the directory; an unmarked one is deleted.
    #[test]
    fn a_marked_copy_is_set_aside_instead_of_discarded() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "newer");
        keep_on_discard(&dir, 900).unwrap();
        discard_or_keep(&dir).unwrap();
        let kept = sibling(&dir, ".diverged-900-0");
        assert_eq!(content(&kept).as_deref(), Some("newer"));
        assert!(!dir.exists() && !keep_path(&dir).exists());
        discard_or_keep(&dir).unwrap();
        dir_with(root.path(), "older");
        discard_or_keep(&dir).unwrap();
        assert!(!dir.exists());
        assert!(!sibling(&dir, ".diverged-900-1").exists());
    }

    #[test]
    fn a_torn_stamp_is_an_error_not_a_first_lineage() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        std::fs::write(stamp_path(&dir), b"{").unwrap();
        assert!(inspect(&dir, false).is_err());
    }
}
