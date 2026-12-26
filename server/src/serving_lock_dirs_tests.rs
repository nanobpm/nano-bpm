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
