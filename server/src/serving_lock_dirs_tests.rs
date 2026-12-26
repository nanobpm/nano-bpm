use super::*;

#[test]
fn split_read_db_directory_is_locked_too() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let journal = a.path().join("journal.jsonl");
    let db = b.path().join("read-model.sqlite");
    let dirs = serving_lock_dirs(Some(&journal), Some(&db));
    assert_eq!(dirs, vec![a.path().to_path_buf(), b.path().to_path_buf()]);
    // A follower holding B's lock refuses the serving node.
    let _follower = nano_server_storage::basecopy_transfer::lock_data_dir(b.path()).unwrap();
    let refused = dirs
        .iter()
        .any(|d| nano_server_storage::basecopy_transfer::lock_data_dir_for_serving(d).is_err());
    assert!(refused);
}

#[test]
fn colocated_directory_is_locked_once_and_memory_locks_nothing() {
    let a = tempfile::tempdir().unwrap();
    let dirs = serving_lock_dirs(
        Some(&a.path().join("journal.jsonl")),
        Some(&a.path().join("read-model.sqlite")),
    );
    assert_eq!(dirs, vec![a.path().to_path_buf()]);
    assert!(serving_lock_dirs(None, None).is_empty());
}

/// #4455 review: a read-model path that is a file symlink into another
/// directory locks the directory the database really lives in, so a follower
/// on that directory and the serving node exclude each other.
#[cfg(unix)]
#[test]
fn file_symlinked_read_db_locks_its_target_directory() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let c = tempfile::tempdir().unwrap();
    let target = b.path().join("read-model.sqlite");
    std::fs::write(&target, b"").unwrap();
    let link = c.path().join("read-model.sqlite");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let dirs = serving_lock_dirs(Some(&a.path().join("journal.jsonl")), Some(&link));
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap();
    let dirs: Vec<PathBuf> = dirs.iter().map(|d| canon(d)).collect();
    assert_eq!(
        dirs,
        vec![canon(a.path()), canon(c.path()), canon(b.path())]
    );
    let _follower = nano_server_storage::basecopy_transfer::lock_data_dir(b.path()).unwrap();
    assert!(
        dirs.iter()
            .any(|d| nano_server_storage::basecopy_transfer::lock_data_dir_for_serving(d).is_err())
    );
    // A dangling link (the database not created yet) resolves the same way.
    std::fs::remove_file(&target).unwrap();
    let dirs = serving_lock_dirs(Some(&a.path().join("journal.jsonl")), Some(&link));
    assert!(dirs.contains(&b.path().to_path_buf()));
    assert!(dirs.contains(&c.path().to_path_buf()));
}

/// #4455 review: a journal that is a file symlink locks both the configured
/// directory (where startup and sealing work) and the target's. After sealing
/// replaces the symlink with a regular file in the configured directory, a
/// second node on that journal with a different read database is refused.
#[cfg(unix)]
#[test]
fn file_symlinked_journal_locks_configured_and_target_directories() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let c = tempfile::tempdir().unwrap();
    let d = tempfile::tempdir().unwrap();
    let target = b.path().join("journal.jsonl");
    std::fs::write(&target, b"").unwrap();
    let journal = a.path().join("journal.jsonl");
    std::os::unix::fs::symlink(&target, &journal).unwrap();
    let db = c.path().join("read-model.sqlite");
    let canon = |p: &Path| std::fs::canonicalize(p).unwrap();
    let dirs = serving_lock_dirs(Some(&journal), Some(&db));
    let got: Vec<PathBuf> = dirs.iter().map(|x| canon(x)).collect();
    assert_eq!(got, vec![canon(a.path()), canon(b.path()), canon(c.path())]);
    let _first: Vec<std::fs::File> = dirs
        .iter()
        .map(|x| nano_server_storage::basecopy_transfer::lock_data_dir_for_serving(x).unwrap())
        .collect();
    // Sealing turns the symlink into a regular active file in A.
    std::fs::remove_file(&journal).unwrap();
    std::fs::write(&journal, b"").unwrap();
    let second = serving_lock_dirs(Some(&journal), Some(&d.path().join("read-model.sqlite")));
    assert!(
        second
            .iter()
            .any(|x| nano_server_storage::basecopy_transfer::lock_data_dir_for_serving(x).is_err()),
        "a second node on the sealed journal must be refused"
    );
}
