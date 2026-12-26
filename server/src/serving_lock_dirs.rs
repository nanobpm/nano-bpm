//! The journal and store files a serving node opens, and the directories it
//! locks for them so a standby follower and a serving node exclude each other.

use std::path::{Path, PathBuf};

use nano_server_storage::seglog;

use crate::readstore::ReadStore;
use crate::shard_db_path;

/// The variable spill store beside the read-model database `db`.
pub(crate) fn var_spill_path(db: &Path) -> PathBuf {
    db.with_file_name("var-spill.sqlite")
}

/// The lean-snapshot variable store beside the journal.
pub(crate) fn var_store_path(journal: &Path) -> PathBuf {
    journal.with_file_name("var-store.sqlite")
}

/// Every top-level journal and store file a serving node may open for
/// writing, built with the same helpers the open sites use. A new store file
/// beside the journal or the database belongs in this list, so
/// [`serving_lock_dirs`] covers it. All partitions are listed, owned or not:
/// ownership is not resolved yet when the locks are taken.
fn serving_store_files(journal: &Path, db: Option<&Path>, partitions: u64) -> Vec<PathBuf> {
    let mut files = vec![
        journal.to_path_buf(),
        journal.with_file_name(seglog::ACTIVE_NAME),
        var_store_path(journal),
    ];
    if let Some(db) = db {
        let shards = std::iter::once(db.to_path_buf())
            .chain((0..partitions).filter_map(|p| shard_db_path(Some(db), p, false)));
        for shard in shards {
            files.push(ReadStore::terminal_archive_path(&shard));
            files.push(shard);
        }
        files.push(var_spill_path(db));
    }
    files
}

/// The distinct directories a serving node must lock: those of every file in
/// [`serving_store_files`] (the journal's and the read-model database's differ
/// when `NANOBPMN_READ_DB` points elsewhere). An in-memory run (no journal)
/// locks nothing. Duplicates are removed so one directory is locked once.
pub(crate) fn serving_lock_dirs(
    journal: Option<&Path>,
    db: Option<&Path>,
    partitions: u64,
) -> Vec<PathBuf> {
    let Some(journal) = journal else {
        return Vec::new();
    };
    // Both the directory a file is configured in and the directory it really
    // lives in (a file symlink followed, as opening the file does). Startup
    // and sealing use the configured path, while writes through the symlink
    // land in the target's directory, so a node must exclude every other
    // process from both (#4455 review).
    let parent = |p: &Path| -> PathBuf {
        p.parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf()
    };
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut seen: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
    for file in serving_store_files(journal, db, partitions) {
        for d in [parent(&file), parent(&resolve_file_symlinks(&file))] {
            if seen.insert(canon(&d)) {
                dirs.push(d);
            }
        }
    }
    dirs
}

/// `path` with every file-level symlink followed (a chain, a relative or a
/// dangling target included), so the result names the file a later open
/// creates or reads. Bounded so a symlink loop stops at the last hop.
fn resolve_file_symlinks(path: &Path) -> PathBuf {
    if let Ok(real) = std::fs::canonicalize(path) {
        return real;
    }
    let mut cur = path.to_path_buf();
    for _ in 0..40 {
        match std::fs::read_link(&cur) {
            Ok(target) => {
                cur = match cur.parent() {
                    Some(dir) if target.is_relative() => dir.join(target),
                    _ => target,
                };
            }
            Err(_) => break,
        }
    }
    cur
}
