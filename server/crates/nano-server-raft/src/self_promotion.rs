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

use nano_server_storage::marker_files::{
    create_dir, create_members_dir, remove_dir_if_present, remove_file_if_present, rename,
    sync_dir_if_present, write_atomic,
};
use serde::{Deserialize, Serialize};

use crate::lineage_gate::History;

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
    /// The [`origin`] of that history. Absent in an intent written before the
    /// field: the predecessor's directory names it then.
    #[serde(default)]
    origin: Option<u64>,
}

/// What a member directory is good for at boot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalKind {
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
pub struct LocalLineage {
    pub history: History,
    pub kind: LocalKind,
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
pub fn stamped_epoch(dir: &Path) -> Result<Option<u64>> {
    Ok(read_json::<Stamp>(&stamp_path(dir))?.map(|s| s.epoch))
}

/// Durably records that the log in `dir` belongs to promotion `epoch`. Never
/// lowers a stamp: one log only ever moves to newer epochs, and a new lineage
/// starts in an empty directory.
pub fn stamp(dir: &Path, epoch: u64) -> Result<()> {
    let epoch = stamped_epoch(dir)?.map_or(epoch, |seen| seen.max(epoch));
    let bytes = serde_json::to_vec(&Stamp { epoch }).map_err(Error::other)?;
    write_atomic(&stamp_path(dir), &bytes)
}

/// `origin.json` inside a member directory: the epoch at which its lineage
/// last began from nothing. It moves and goes with the log it describes.
#[derive(Serialize, Deserialize)]
struct Origin {
    epoch: u64,
}

fn origin_in(dir: &Path) -> Result<u64> {
    Ok(read_json::<Origin>(&dir.join("origin.json"))?.map_or(0, |o| o.epoch))
}

/// The epoch at which the lineage this node holds in `dir` last began from
/// nothing; 0: never. While a promotion is still forming that is the lineage
/// it carries over, not the partial one in `dir`.
pub fn origin(dir: &Path) -> Result<u64> {
    if stamped_epoch(dir)?.is_none()
        && let Some(intent) = read_json::<Intent>(&intent_path(dir))?
    {
        if let Some(origin) = intent.origin {
            return Ok(origin);
        }
        let kept = superseded_dir(dir);
        if kept.try_exists()? {
            return origin_in(&kept);
        }
    }
    origin_in(dir)
}

/// Durably records [`origin`]. Write it before the stamp that commits `dir`.
pub fn record_origin(dir: &Path, epoch: u64) -> Result<()> {
    if origin_in(dir)? == epoch {
        return Ok(());
    }
    let bytes = serde_json::to_vec(&Origin { epoch }).map_err(Error::other)?;
    write_atomic(&dir.join("origin.json"), &bytes)
}

/// Withdraws the stamp of a lineage a newer one replaced, so this node no
/// longer resumes it after a restart.
pub fn unstamp(dir: &Path) -> Result<()> {
    remove_file_if_present(&stamp_path(dir))?;
    sync_dir_if_present(dir)
}

/// Step 1: makes `dir` free for the lineage of `epoch`, keeping what it held.
/// `from` is the history the promotion carries over, `origin` that history's
/// [`origin`]. Safe to repeat.
pub fn begin(dir: &Path, epoch: u64, from: History, origin: u64) -> Result<()> {
    create_members_dir(dir)?;
    let kept = superseded_dir(dir);
    if stamped_epoch(dir)?.is_some() {
        // A committed promotion whose cleanup was cut short.
        remove_dir_if_present(&kept)?;
    }
    let intent = serde_json::to_vec(&Intent {
        epoch,
        from,
        origin: Some(origin),
    })
    .map_err(Error::other)?;
    write_atomic(&intent_path(dir), &intent)?;
    if kept.try_exists()? {
        // An earlier attempt never committed: only `kept` holds history.
        remove_dir_if_present(dir)?;
    } else if dir.try_exists()? {
        rename(dir, &kept)?;
    } else {
        // `kept` existing is what says "`dir` is the new lineage".
        create_dir(&kept)?;
    }
    sync_parent(dir)
}

/// Step 3: the lineage in `dir` is complete and durable from here on.
pub fn commit(dir: &Path, epoch: u64) -> Result<()> {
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
pub fn keep_on_discard(dir: &Path, epoch: u64) -> Result<()> {
    let bytes = serde_json::to_vec(&Stamp { epoch }).map_err(Error::other)?;
    write_atomic(&keep_path(dir), &bytes)
}

/// Discards the superseded log in `dir`, unless [`keep_on_discard`] asked for
/// it to be set aside.
pub fn discard_or_keep(dir: &Path) -> Result<()> {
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

/// Undoes a promotion that never committed: what [`begin`] moved aside goes
/// back to `dir`, over the partial lineage there. Only for an unstamped `dir`.
fn roll_back(dir: &Path) -> Result<()> {
    let kept = superseded_dir(dir);
    if kept.try_exists()? {
        remove_dir_if_present(dir)?;
        rename(&kept, dir)?;
        sync_parent(dir)?;
    }
    Ok(())
}

/// Removes `dir` and anything a promotion kept beside it: a live leader's
/// lineage replaces them all.
pub fn discard(dir: &Path) -> Result<()> {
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
///
/// Whatever a promotion left beside the copy is settled first, so that the
/// rename is the one commit point: a crash before it leaves the copy in `dir`
/// (or where [`inspect`] restores it from), one after it leaves nothing the
/// next boot could host beside the archive.
pub fn set_aside(dir: &Path, epoch: u64) -> Result<Option<PathBuf>> {
    if stamped_epoch(dir)?.is_none() {
        roll_back(dir)?;
    }
    forget_attempt(dir)?;
    if !dir.try_exists()? {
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
    rename(dir, &target)?;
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
pub fn inspect(dir: &Path, owned: bool) -> Result<LocalLineage> {
    if stamped_epoch(dir)?.is_none()
        && let Some(intent) = read_json::<Intent>(&intent_path(dir))?
    {
        if owned && intent.from.entries > 0 {
            return Ok(LocalLineage {
                history: intent.from,
                kind: LocalKind::Forming,
            });
        }
        roll_back(dir)?;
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
    use nano_server_storage::marker_files::faults;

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
        begin(&dir, 3, history(0, 9), 0).unwrap();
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
        begin(&dir, 3, history(2, 9), 0).unwrap();
        dir_with(root.path(), "partial");
        // A second attempt in the same process keeps the original too.
        begin(&dir, 4, history(2, 9), 0).unwrap();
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
            origin: None,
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
        begin(&dir, 3, history(0, 9), 0).unwrap();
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
        begin(&dir, 1, history(0, 9), 0).unwrap();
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
        begin(&dir, 3, history(2, 9), 0).unwrap();
        let found = inspect(&dir, true).unwrap();
        assert_eq!(found.kind, LocalKind::Forming);
        assert_eq!(found.history, history(2, 9));
    }

    #[test]
    fn an_origin_stays_with_its_lineage() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "log");
        assert_eq!(origin(&dir).unwrap(), 0);
        record_origin(&dir, 1).unwrap();
        commit(&dir, 1).unwrap();
        assert_eq!(origin(&dir).unwrap(), 1, "it survives the commit");
        discard(&dir).unwrap();
        assert_eq!(origin(&dir).unwrap(), 0, "the next lineage has its own");
    }

    /// #5007 review: a promotion that crashed before its own origin was
    /// recorded is formed again from the history it carried, so that history's
    /// origin counts, not the partial directory's.
    #[test]
    fn an_interrupted_promotion_keeps_the_origin_it_carried() {
        let root = tempfile::tempdir().unwrap();
        let dir = dir_with(root.path(), "old");
        // Learned in memory only: the old directory does not know it.
        begin(&dir, 300, history(200, 9), 200).unwrap();
        dir_with(root.path(), "partial");
        assert_eq!(inspect(&dir, true).unwrap().kind, LocalKind::Forming);
        assert_eq!(origin(&dir).unwrap(), 200);
        record_origin(&dir, 200).unwrap();
        commit(&dir, 300).unwrap();
        assert_eq!(origin(&dir).unwrap(), 200, "the retry commits it");
    }

    /// An intent of a build before the field: the predecessor names the origin,
    /// whether or not it was moved aside yet.
    #[test]
    fn an_intent_without_an_origin_falls_back_to_the_predecessor() {
        for moved in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let dir = dir_with(root.path(), "old");
            record_origin(&dir, 200).unwrap();
            let intent = br#"{"epoch":300,"from":{"epoch":200,"term":1,"entries":9}}"#;
            write_atomic(&intent_path(&dir), intent).unwrap();
            if moved {
                rename(&dir, &superseded_dir(&dir)).unwrap();
                dir_with(root.path(), "partial");
            }
            assert_eq!(inspect(&dir, true).unwrap().kind, LocalKind::Forming);
            assert_eq!(origin(&dir).unwrap(), 200, "moved: {moved}");
        }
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
        begin(&dir, 3, history(2, 9), 0).unwrap();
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

    /// Everything a directory below `raft` holds, by its content. A directory
    /// without the content file holds nothing usable.
    fn copies(root: &Path) -> Vec<(String, String)> {
        let mut found: Vec<_> = std::fs::read_dir(root.join("raft"))
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                content(&e.path()).map(|held| (held, name))
            })
            .collect();
        found.sort();
        found
    }

    /// The directories that hold `held`.
    fn holding(root: &Path, held: &str) -> Vec<String> {
        let all = copies(root).into_iter();
        all.filter(|(h, _)| h == held).map(|(_, n)| n).collect()
    }

    /// An archive of an earlier divergence, which nothing may ever delete.
    const ARCHIVE: &str = "p0.diverged-1-0";

    /// Prepares the directory an operation starts from.
    type Arrange<'a> = &'a dyn Fn(&Path);

    /// One operation of the protocol and what must hold after a restart.
    struct Case<'a> {
        name: &'a str,
        arrange: Arrange<'a>,
        act: &'a dyn Fn(&Path) -> Result<()>,
        /// What the next process does with the directory it finds.
        restart: &'a dyn Fn(&Path) -> Result<()>,
        /// Checks the data root. `true`: the operation had finished, so its
        /// result must have survived.
        check: &'a dyn Fn(&Path, bool, &str),
    }

    impl Case<'_> {
        fn start(&self) -> (tempfile::TempDir, PathBuf) {
            let root = tempfile::tempdir().unwrap();
            let archive = root.path().join("raft").join(ARCHIVE);
            std::fs::create_dir_all(&archive).unwrap();
            std::fs::write(archive.join("content"), "archive").unwrap();
            let dir = root.path().join("raft").join("p0");
            (self.arrange)(&dir);
            (root, dir)
        }

        fn verify(&self, root: &Path, finished: bool, at: &str) {
            let at = format!("{}: {at}", self.name);
            assert_eq!(holding(root, "archive"), [ARCHIVE], "{at}");
            (self.check)(root, finished, &at);
        }

        /// Kills the operation before each of its changes to the disk, and the
        /// restart after it before each of its own.
        fn survives_a_crash_at_every_step(&self) {
            for killed_at in 0.. {
                let mut finished = false;
                for restart_killed_at in 0.. {
                    let (root, dir) = self.start();
                    let done = faults::stop_after(killed_at, || (self.act)(&dir));
                    finished = done.is_some();
                    done.transpose().unwrap();
                    let restarted = faults::stop_after(restart_killed_at, || (self.restart)(&dir));
                    let through = restarted.is_some();
                    restarted.transpose().unwrap();
                    (self.restart)(&dir).unwrap();
                    let at = format!("killed at {killed_at}, then at {restart_killed_at}");
                    self.verify(root.path(), finished, &at);
                    if through {
                        break;
                    }
                }
                if finished {
                    assert!(killed_at > 0, "{}: no crash point", self.name);
                    return;
                }
            }
        }

        /// Restarts from every disk a power loss during the operation could
        /// leave, and again from every disk one during that restart could.
        #[cfg(unix)]
        fn survives_a_power_loss_at_every_step(&self) {
            use nano_server_storage::powerloss::{Image, Recorder};

            let after_loss = |image: &Image, finished: bool, at: &str| {
                let lost = tempfile::tempdir().unwrap();
                image.restore(lost.path());
                let recorder = Recorder::start(lost.path());
                (self.restart)(&lost.path().join("raft").join("p0")).unwrap();
                let images = recorder.take_images();
                self.verify(lost.path(), finished, at);
                images
            };
            let (root, dir) = self.start();
            let recorder = Recorder::start(root.path());
            (self.act)(&dir).unwrap();
            recorder.step("finished");
            let images = recorder.take_images();
            assert!(images.len() > 3, "{}: {}", self.name, images.len());
            for (n, image) in images.iter().enumerate() {
                let finished = image.after.is_some();
                let at = format!("power loss {n} ({:?})", image.loss);
                for (m, again) in after_loss(image, finished, &at).iter().enumerate() {
                    let at = format!("{at}, then {m} ({:?})", again.loss);
                    after_loss(again, finished, &at);
                }
            }
        }

        fn run(&self) {
            self.survives_a_crash_at_every_step();
            #[cfg(unix)]
            self.survives_a_power_loss_at_every_step();
        }
    }

    fn fill(dir: &Path, content: &str) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("content"), content).unwrap();
    }

    /// A stamped copy, `old`, whose commit had not yet removed the `older` one
    /// it replaced.
    fn commit_cut_short(dir: &Path) {
        fill(dir, "older");
        begin(dir, 2, history(0, 9), 0).unwrap();
        fill(dir, "old");
        stamp(dir, 2).unwrap();
    }

    fn boot(dir: &Path) -> Result<()> {
        inspect(dir, false).map(drop)
    }

    fn assert_settled(root: &Path, at: &str) {
        let dir = root.join("raft").join("p0");
        assert!(!superseded_dir(&dir).exists(), "{at}");
        assert!(!intent_path(&dir).exists(), "{at}");
    }

    /// A promotion that did not commit leaves the copy it started from, and
    /// only that one, whatever an earlier attempt or cleanup left beside it.
    #[test]
    fn a_begin_stopped_anywhere_leaves_the_old_copy() {
        let first = |dir: &Path| fill(dir, "old");
        let retried = |dir: &Path| {
            fill(dir, "old");
            begin(dir, 2, history(0, 9), 0).unwrap();
            fill(dir, "partial");
        };
        let cases: [(&str, Arrange<'_>); 3] = [
            ("the first lineage", &first),
            ("over a commit cut short", &commit_cut_short),
            ("a second attempt", &retried),
        ];
        for (name, arrange) in cases {
            Case {
                name,
                arrange,
                act: &|dir| begin(dir, 3, history(0, 9), 0),
                restart: &boot,
                check: &|root, _, at| {
                    assert_eq!(holding(root, "old"), ["p0"], "{at}");
                    assert_eq!(copies(root).len(), 2, "{at}: {:?}", copies(root));
                    assert_settled(root, at);
                },
            }
            .run();
        }
    }

    /// The owner forms the lineage again from its journal; until that commits
    /// the old copy stays where the promotion put it.
    #[test]
    fn an_owner_stopped_anywhere_in_begin_still_has_the_old_copy() {
        Case {
            name: "owner",
            arrange: &|dir| fill(dir, "old"),
            act: &|dir| begin(dir, 3, history(0, 9), 0),
            restart: &|dir| {
                if inspect(dir, true)?.kind == LocalKind::Forming {
                    begin(dir, 4, history(0, 9), 0)?;
                }
                Ok(())
            },
            check: &|root, finished, at| {
                let held = holding(root, "old");
                assert_eq!(held.len(), 1, "{at}: {held:?}");
                assert!(!finished || held == ["p0.superseded"], "{at}: {held:?}");
            },
        }
        .run();
    }

    /// The stamp is the one commit point: before it the old copy is back,
    /// after it the new one stays. Never both, never neither.
    #[test]
    fn a_commit_stopped_anywhere_leaves_the_old_or_the_new_copy() {
        Case {
            name: "commit",
            arrange: &|dir| {
                fill(dir, "old");
                begin(dir, 3, history(0, 9), 0).unwrap();
                fill(dir, "new");
            },
            act: &|dir| commit(dir, 3),
            restart: &boot,
            check: &|root, finished, at| {
                let stamped = stamped_epoch(&root.join("raft").join("p0")).unwrap();
                let usable = if stamped == Some(3) { "new" } else { "old" };
                assert!(!finished || usable == "new", "{at}: lost after the commit");
                assert_eq!(holding(root, usable), ["p0"], "{at}");
                assert_eq!(copies(root).len(), 2, "{at}: {:?}", copies(root));
                assert_settled(root, at);
            },
        }
        .run();
    }

    /// Setting a copy aside never loses or duplicates it, also when it is the
    /// one an unfinished promotion moved away. The rename is the one commit
    /// point: before it the copy is still usable, after it nothing beside the
    /// archive is, neither a partial lineage nor a copy this one replaced.
    #[test]
    fn a_copy_being_set_aside_survives_a_stop_anywhere() {
        let whole = |dir: &Path| {
            fill(dir, "old");
            stamp(dir, 2).unwrap();
        };
        let forming = |dir: &Path| {
            fill(dir, "old");
            begin(dir, 3, history(0, 9), 0).unwrap();
            fill(dir, "partial");
        };
        let cases: [(&str, Arrange<'_>); 3] = [
            ("whole", &whole),
            ("forming", &forming),
            ("over a commit cut short", &commit_cut_short),
        ];
        for (name, arrange) in cases {
            for owned in [false, true] {
                Case {
                    name: &format!("{name}, owned: {owned}"),
                    arrange,
                    act: &|dir| set_aside(dir, 2).map(drop),
                    restart: &|dir| inspect(dir, owned).map(drop),
                    check: &|root, finished, at| {
                        let held = holding(root, "old");
                        assert_eq!(held.len(), 1, "{at}: {held:?}");
                        let archived = held == ["p0.diverged-2-0"];
                        assert!(!finished || archived, "{at}: {held:?}");
                        let dir = root.join("raft").join("p0");
                        if !archived && owned && intent_path(&dir).exists() {
                            // The owner forms the lineage again, over the copy.
                            return;
                        }
                        assert!(archived || held == ["p0"], "{at}: {held:?}");
                        assert_eq!(copies(root).len(), 2, "{at}: {:?}", copies(root));
                        assert_settled(root, at);
                    },
                }
                .run();
            }
        }
    }

    /// Once a copy is marked, whoever discards the directory and however often
    /// that is cut short, the copy ends up in exactly one archive.
    #[test]
    fn a_marked_copy_survives_a_discard_stopped_anywhere() {
        let whole = |dir: &Path| {
            fill(dir, "newer");
            keep_on_discard(dir, 900).unwrap();
        };
        let forming = |dir: &Path| {
            fill(dir, "newer");
            begin(dir, 3, history(0, 9), 0).unwrap();
            fill(dir, "partial");
            keep_on_discard(dir, 900).unwrap();
        };
        let uncleaned = |dir: &Path| {
            commit_cut_short(dir);
            fill(dir, "newer");
            keep_on_discard(dir, 900).unwrap();
        };
        let cases: [(&str, Arrange<'_>); 3] = [
            ("whole", &whole),
            ("forming", &forming),
            ("over a commit cut short", &uncleaned),
        ];
        for (name, arrange) in cases {
            Case {
                name,
                arrange,
                act: &discard_or_keep,
                restart: &|dir| {
                    boot(dir)?;
                    discard_or_keep(dir)
                },
                check: &|root, _, at| {
                    assert_eq!(holding(root, "newer"), ["p0.diverged-900-0"], "{at}");
                    assert_eq!(copies(root).len(), 2, "{at}: {:?}", copies(root));
                    let dir = root.join("raft").join("p0");
                    assert!(!dir.exists() && !keep_path(&dir).exists(), "{at}");
                },
            }
            .run();
        }
    }

    /// The mark itself: writing it leaves the copy where it is.
    #[test]
    fn marking_a_copy_stopped_anywhere_leaves_it_in_place() {
        Case {
            name: "mark",
            arrange: &|dir| fill(dir, "newer"),
            act: &|dir| keep_on_discard(dir, 900),
            restart: &boot,
            check: &|root, finished, at| {
                assert_eq!(holding(root, "newer"), ["p0"], "{at}");
                let marked = keep_path(&root.join("raft").join("p0")).exists();
                assert!(!finished || marked, "{at}");
            },
        }
        .run();
    }

    /// A live leader's lineage replaces everything: repeating a discard that
    /// was cut short removes the rest, and never an archive.
    #[test]
    fn a_discard_stopped_anywhere_is_finished_by_the_next() {
        Case {
            name: "discard",
            arrange: &|dir| {
                fill(dir, "old");
                begin(dir, 3, history(0, 9), 0).unwrap();
                fill(dir, "partial");
            },
            act: &discard,
            restart: &|dir| {
                boot(dir)?;
                let root = dir.parent().and_then(Path::parent).unwrap();
                assert!(copies(root).len() <= 2, "{:?}", copies(root));
                discard(dir)
            },
            check: &|root, _, at| {
                assert_eq!(copies(root).len(), 1, "{at}: {:?}", copies(root));
                assert_settled(root, at);
            },
        }
        .run();
    }
}
