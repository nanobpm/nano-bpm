//! Base-copy pull (#4330): resumable per file, checksum-checked,
//! rate-limited, and never adoptable half-way.

use std::io::Read;

use super::*;
use crate::basecopy::recover_base_copy;
use crate::basecopy::tests::{Node, dump_tables, engine_json, temp_dir};

/// A source that serves at most `budget` bytes in total, then fails as a
/// dropped connection does, and can corrupt one file's bytes.
struct Flaky {
    inner: DirSource,
    budget: u64,
    corrupt: Option<String>,
}

impl CopySource for Flaky {
    fn manifest(&mut self) -> io::Result<Manifest> {
        self.inner.manifest()
    }

    fn read_from(&mut self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let mut bytes = Vec::new();
        self.inner
            .read_from(path, offset)?
            .read_to_end(&mut bytes)?;
        if self.corrupt.as_deref() == Some(path)
            && let Some(b) = bytes.first_mut()
        {
            *b ^= 0xff;
        }
        let allowed = usize::try_from(self.budget)
            .unwrap_or(usize::MAX)
            .min(bytes.len());
        self.budget -= allowed as u64;
        bytes.truncate(allowed);
        Ok(Box::new(io::Cursor::new(bytes)))
    }
}

fn source_copy(tag: &str) -> (Node, PathBuf, Manifest) {
    let node = Node::loaded(tag, 3);
    let outbox = temp_dir(&format!("{tag}-outbox"));
    let manifest = node.copy(&outbox).unwrap();
    (node, outbox, manifest)
}

fn total(m: &Manifest) -> u64 {
    m.files.iter().map(|f| f.bytes).sum()
}

#[test]
fn a_pulled_copy_recovers_the_source_state_at_b() {
    let (node, outbox, manifest) = source_copy("pull-at-b");
    let dest = temp_dir("pull-at-b-dest");
    let report =
        pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    assert_eq!(report.manifest, manifest);
    assert_eq!(report.transferred, total(&manifest));
    let b = manifest.base_position as usize;
    let (engine, recovery, _) = recover_base_copy(&dest, None).unwrap();
    assert_eq!(recovery.total_events, b as u64);
    let reference = nanobpmn_engine_core::Engine::replay(node.events[..b].iter().cloned());
    assert_eq!(engine_json(&engine), engine_json(&reference));
    assert_eq!(
        dump_tables(&dest.join("read-model.sqlite")),
        dump_tables(&outbox.join("read-model.sqlite"))
    );
}

#[test]
fn a_pull_cut_off_anywhere_resumes_without_corruption() {
    let (_node, outbox, manifest) = source_copy("pull-resume");
    let size = total(&manifest);
    // Cut the transfer at several points, including inside files.
    for cut in [1, size / 3, size / 2 + 17, size - 1] {
        let dest = temp_dir(&format!("pull-resume-dest-{cut}"));
        let mut flaky = Flaky {
            inner: DirSource::new(&outbox),
            budget: cut,
            corrupt: None,
        };
        let err = pull_base_copy(&mut flaky, &dest, &PullOptions::default()).unwrap_err();
        assert!(matches!(err, PullError::Io(_)), "{err}");
        // A cut-off pull is never adoptable.
        assert!(matches!(
            crate::basecopy::startup_check(&dest, None),
            Err(BaseCopyError::Incomplete)
        ));
        let report =
            pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
        assert_eq!(report.transferred, size - cut, "resumed from {cut}");
        assert_eq!(report.manifest, manifest);
        assert!(!dest.join(PULL_STATE_NAME).exists());
        recover_base_copy(&dest, None).unwrap();
    }
}

#[test]
fn a_torn_partial_file_is_fetched_again() {
    let (_node, outbox, manifest) = source_copy("pull-torn");
    let dest = temp_dir("pull-torn-dest");
    let first = &manifest.files[0];
    let mut flaky = Flaky {
        inner: DirSource::new(&outbox),
        budget: first.bytes / 2,
        corrupt: None,
    };
    pull_base_copy(&mut flaky, &dest, &PullOptions::default()).unwrap_err();
    // Garble the bytes already on disk (a torn write after a crash).
    let part = part_path(&dest.join(&first.path));
    let mut raw = fs::read(&part).unwrap();
    assert!(!raw.is_empty());
    raw[0] ^= 0xff;
    fs::write(&part, raw).unwrap();
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    recover_base_copy(&dest, None).unwrap();
}

#[test]
fn bytes_that_do_not_match_the_manifest_are_refused() {
    let (_node, outbox, manifest) = source_copy("pull-corrupt");
    let dest = temp_dir("pull-corrupt-dest");
    let victim = manifest.files[0].path.clone();
    let mut flaky = Flaky {
        inner: DirSource::new(&outbox),
        budget: u64::MAX,
        corrupt: Some(victim.clone()),
    };
    match pull_base_copy(&mut flaky, &dest, &PullOptions::default()) {
        Err(PullError::Checksum(p)) => assert_eq!(p, victim),
        other => panic!("expected a checksum refusal, got {other:?}"),
    }
    assert!(!dest.join(&victim).exists());
}

#[test]
fn a_new_source_copy_restarts_the_pull() {
    let (node, outbox, manifest) = source_copy("pull-newer");
    let dest = temp_dir("pull-newer-dest");
    let mut flaky = Flaky {
        inner: DirSource::new(&outbox),
        budget: total(&manifest) / 2,
        corrupt: None,
    };
    pull_base_copy(&mut flaky, &dest, &PullOptions::default()).unwrap_err();
    let outbox2 = temp_dir("pull-newer-outbox2");
    let mut changed = node.copy(&outbox2).unwrap();
    // Same node, same B: make the manifest differ as a later copy's would.
    changed.base_position = manifest.base_position;
    assert_eq!(
        changed, manifest,
        "a second copy of an idle node is identical"
    );
    let mut state: Manifest =
        serde_json::from_slice(&fs::read(dest.join(PULL_STATE_NAME)).unwrap()).unwrap();
    state.base_position += 1;
    fs::write(
        dest.join(PULL_STATE_NAME),
        serde_json::to_vec(&state).unwrap(),
    )
    .unwrap();
    let report = pull_base_copy(
        &mut DirSource::new(&outbox2),
        &dest,
        &PullOptions::default(),
    )
    .unwrap();
    assert_eq!(
        report.transferred,
        total(&manifest),
        "pulled from the start"
    );
}

#[test]
fn a_destination_with_other_files_is_refused() {
    let (_node, outbox, _) = source_copy("pull-dirty");
    let dest = temp_dir("pull-dirty-dest");
    fs::create_dir_all(&dest).unwrap();
    fs::write(dest.join("journal.jsonl"), b"{}\n").unwrap();
    assert!(matches!(
        pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()),
        Err(PullError::DestinationNotEmpty(_))
    ));
}

#[test]
fn the_rate_limit_holds_the_average_rate() {
    let (_node, outbox, manifest) = source_copy("pull-rate");
    let dest = temp_dir("pull-rate-dest");
    let size = total(&manifest);
    // Aim for about half a second.
    let rate = (size * 2).max(1);
    let started = Instant::now();
    pull_base_copy(
        &mut DirSource::new(&outbox),
        &dest,
        &PullOptions {
            rate_bytes_per_sec: rate,
        },
    )
    .unwrap();
    assert!(
        started.elapsed() >= Duration::from_millis(450),
        "{size} bytes at {rate} B/s took {:?}",
        started.elapsed()
    );
}

#[test]
fn unsafe_manifest_paths_are_refused() {
    for p in [
        "../x",
        "/etc/passwd",
        "a/../../b",
        "",
        "x.part",
        PULL_STATE_NAME,
        MANIFEST_NAME,
        IN_PROGRESS_NAME,
        "a\\b",
    ] {
        assert!(!safe_relative(p), "{p:?}");
    }
    assert!(safe_relative("external/history-archive/seg.1"));
    assert!(safe_relative("read-model.sqlite"));
}

#[test]
fn the_source_serves_only_listed_files_within_their_length() {
    let (_node, outbox, manifest) = source_copy("pull-serve");
    let src = DirSource::new(&outbox);
    assert!(src.open(&manifest, "../etc", 0).is_err());
    assert!(src.open(&manifest, MANIFEST_NAME, 0).is_err());
    let f = &manifest.files[0];
    assert!(src.open(&manifest, &f.path, f.bytes + 1).is_err());
    let (_, left) = src.open(&manifest, &f.path, f.bytes).unwrap();
    assert_eq!(left, 0);
}

#[test]
fn an_outbox_copy_verifies_again_after_it_was_served() {
    let (_node, outbox, manifest) = source_copy("pull-reverify");
    assert_eq!(verify_base_copy(&outbox).unwrap(), manifest);
    let dest = temp_dir("pull-reverify-dest");
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    assert_eq!(verify_base_copy(&outbox).unwrap(), manifest);
    let names: Vec<_> = fs::read_dir(&outbox)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(verify_base_copy(&outbox).unwrap(), manifest, "{names:?}");
}

#[cfg(unix)]
#[test]
fn a_pulled_copy_is_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let (_node, outbox, _) = source_copy("pull-private");
    let dest = temp_dir("pull-private-dest");
    fs::create_dir_all(&dest).unwrap();
    fs::set_permissions(&dest, fs::Permissions::from_mode(0o755)).unwrap();
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    let mode = fs::metadata(&dest).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);
}

#[test]
fn a_completed_file_corrupted_at_the_same_size_is_fetched_again() {
    let (_node, outbox, manifest) = source_copy("pull-same-size");
    let dest = temp_dir("pull-same-size-dest");
    // Cut off after the first file has been renamed into place.
    let first = &manifest.files[0];
    let mut flaky = Flaky {
        inner: DirSource::new(&outbox),
        budget: first.bytes + 1,
        corrupt: None,
    };
    assert!(pull_base_copy(&mut flaky, &dest, &PullOptions::default()).is_err());
    let target = dest.join(&first.path);
    let mut bytes = fs::read(&target).unwrap();
    bytes[0] ^= 0xff;
    fs::write(&target, &bytes).unwrap();
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
}

#[test]
fn a_pull_cut_off_after_the_marker_alone_resumes() {
    let (_node, outbox, _) = source_copy("pull-marker-only");
    let dest = temp_dir("pull-marker-only-dest");
    fs::create_dir_all(&dest).unwrap();
    File::create(dest.join(IN_PROGRESS_NAME)).unwrap();
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
}

#[test]
fn a_finished_pull_is_accepted_again() {
    let (_node, outbox, manifest) = source_copy("pull-finished");
    let dest = temp_dir("pull-finished-dest");
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    let again =
        pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    assert_eq!(again.manifest, manifest);
    assert_eq!(again.transferred, 0);
}

#[test]
fn replacing_a_changed_copy_keeps_the_marker_and_state() {
    let dest = temp_dir("pull-clear-payload");
    fs::create_dir_all(&dest).unwrap();
    File::create(dest.join(IN_PROGRESS_NAME)).unwrap();
    File::create(dest.join(PULL_STATE_NAME)).unwrap();
    fs::write(dest.join("journal-0"), b"x").unwrap();
    clear_payload(&dest).unwrap();
    assert!(dest.join(IN_PROGRESS_NAME).exists());
    assert!(dest.join(PULL_STATE_NAME).exists());
    assert!(!dest.join("journal-0").exists());
}

#[test]
fn an_attach_cut_off_during_recovery_resumes() {
    let (_node, outbox, manifest) = source_copy("pull-recovering");
    let dest = temp_dir("pull-recovering-dest");
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    // Recovered (manifest retired), then killed before the backfills ended.
    let (_, first, _) = recover_pulled_copy(&dest, None).unwrap();
    assert!(!dest.join(MANIFEST_NAME).exists());
    let again =
        pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    assert_eq!(again.manifest, manifest);
    assert_eq!(again.transferred, 0);
    let (_, second, resumed) = recover_pulled_copy(&dest, None).unwrap();
    assert_eq!(resumed, manifest);
    assert_eq!(second.total_events, first.total_events);
    finish_recovery(&dest).unwrap();
    assert!(!dest.join(RECOVERING_NAME).exists());
    // Done: the directory is now an ordinary node, never pulled into again.
    assert!(matches!(
        pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()),
        Err(PullError::DestinationNotEmpty(_))
    ));
}

#[test]
fn an_attach_cut_off_after_the_adoption_marker_resumes() {
    let (_node, outbox, manifest) = source_copy("pull-adopting");
    let dest = temp_dir("pull-adopting-dest");
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    // Killed after startup_check wrote the adoption marker, before it
    // retired the manifest: both files are present.
    fs::write(
        dest.join(ADOPTING_NAME),
        b"{\"source_history_archive_id\":7}",
    )
    .unwrap();
    assert!(dest.join(MANIFEST_NAME).exists());
    let again =
        pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    assert_eq!(again.manifest, manifest);
    assert_eq!(again.transferred, 0);
    let (_, _, resumed) = recover_pulled_copy(&dest, None).unwrap();
    assert_eq!(resumed, manifest);
    assert!(!dest.join(ADOPTING_NAME).exists());
    assert!(!dest.join(MANIFEST_NAME).exists());
}

fn active_bytes(dir: &Path) -> Vec<u8> {
    fs::read(dir.join(crate::seglog::ACTIVE_NAME)).unwrap()
}

#[test]
fn follow_refuses_an_ordinary_node_directory() {
    // A node's own data directory: a journal at a batch boundary, never
    // attached. Following it would append the source's records to it.
    let node = Node::loaded("follow-ordinary", 3);
    assert!(!adoption_pending(&node.dir));
    let before = active_bytes(&node.dir);
    let err = check_attached(&node.dir, "http://source.example.com").unwrap_err();
    assert!(err.to_string().contains("not an attached standby"), "{err}");
    assert_eq!(active_bytes(&node.dir), before);
}

#[test]
fn follow_accepts_only_a_completed_attach_from_the_same_source() {
    let (_node, outbox, _) = source_copy("follow-attached");
    let dest = temp_dir("follow-attached-dest");
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    recover_pulled_copy(&dest, None).unwrap();
    finish_recovery(&dest).unwrap();
    // Recovered but the attach did not record completion: refused.
    assert!(check_attached(&dest, "http://a.example.com").is_err());
    record_attached(&dest, "http://a.example.com/", "j1", Some(7)).unwrap();
    check_attached(&dest, "http://a.example.com").unwrap();
    let err = check_attached(&dest, "http://b.example.com").unwrap_err();
    assert!(err.to_string().contains("was attached to"), "{err}");
}

#[test]
fn a_second_follower_is_refused() {
    let node = Node::loaded("follow-lock", 1);
    let before = active_bytes(&node.dir);
    let held = lock_data_dir(&node.dir).unwrap();
    let err = lock_data_dir(&node.dir).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "{err}");
    assert_eq!(active_bytes(&node.dir), before);
    drop(held);
    lock_data_dir(&node.dir).unwrap();
}

#[test]
fn serving_an_attached_standby_invalidates_the_attachment() {
    let (_node, outbox, _) = source_copy("serve-attached");
    let dest = temp_dir("serve-attached-dest");
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    recover_pulled_copy(&dest, None).unwrap();
    finish_recovery(&dest).unwrap();
    record_attached(&dest, "http://a.example.com/", "j1", Some(7)).unwrap();
    check_attached(&dest, "http://a.example.com").unwrap();
    // #4333: without a completed go-live its source may still lead.
    let refused = lock_data_dir_for_serving(&dest, || Ok(()))
        .unwrap_err()
        .to_string();
    assert!(refused.contains("go-live"), "{refused}");
    check_attached(&dest, "http://a.example.com").unwrap();
    let ticket = crate::handover::Ticket {
        attempt: "a1".into(),
        position: 1,
        standby_id: "s1".into(),
        documents: None,
    };
    crate::handover::store(
        &dest,
        &crate::handover::Record::Leading {
            ticket,
            source_unreachable: false,
            activated: false,
            documents_changed: false,
        },
    )
    .unwrap();
    // Refused settings leave the directory as it was.
    let other = || Err(BaseCopyError::Adoption("other stores".into()));
    let refused = lock_data_dir_for_serving(&dest, other).unwrap_err();
    assert!(refused.to_string().contains("other stores"), "{refused}");
    assert!(dest.join(ATTACHED_NAME).exists());
    let held = lock_data_dir_for_serving(&dest, || Ok(())).unwrap();
    assert!(!dest.join(ATTACHED_NAME).exists());
    // A follower is refused while the node serves, and after it stops the
    // directory needs a fresh attach: its journal may hold local events.
    assert!(lock_data_dir(&dest).is_err());
    drop(held);
    assert!(check_attached(&dest, "http://a.example.com").is_err());
}

/// #4333: a former standby that leads again after a rollback is still held to
/// the stores it took over; a source that never was one is not.
#[test]
fn a_resumed_directory_is_checked_only_if_it_took_over() {
    for took_over in [false, true] {
        let dest = temp_dir("resumed");
        fs::create_dir_all(&dest).unwrap();
        let ticket = crate::handover::Ticket {
            attempt: "a1".into(),
            position: 1,
            standby_id: "s1".into(),
            documents: None,
        };
        crate::handover::store(
            &dest,
            &crate::handover::Record::Resumed {
                ticket,
                took_over,
                took_documents: false,
            },
        )
        .unwrap();
        let other = || Err(BaseCopyError::Adoption("other stores".into()));
        assert_eq!(lock_data_dir_for_serving(&dest, other).is_err(), took_over);
        lock_data_dir_for_serving(&dest, || Ok(())).unwrap();
    }
}

#[test]
fn an_attach_holds_the_lock_from_before_the_pull() {
    let (_node, outbox, _) = source_copy("lock-before-pull");
    let dest = temp_dir("lock-before-pull-dest");
    fs::create_dir_all(&dest).unwrap();
    // The attach takes the lock before the pull validates the empty
    // directory, so a serving node starting meanwhile is refused.
    let held = lock_data_dir(&dest).unwrap();
    assert!(lock_data_dir_for_serving(&dest, || Ok(())).is_err());
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    recover_pulled_copy(&dest, None).unwrap();
    drop(held);
}

/// #4455 review: the attach record carries the source journal identity, and
/// a record without one (an older attach) is refused rather than followed.
#[test]
fn attach_record_names_the_source_journal() {
    let (_node, outbox, _) = source_copy("attach-journal");
    let dest = temp_dir("attach-journal-dest");
    pull_base_copy(&mut DirSource::new(&outbox), &dest, &PullOptions::default()).unwrap();
    recover_pulled_copy(&dest, None).unwrap();
    finish_recovery(&dest).unwrap();
    record_attached(&dest, "http://a.example.com", "j1", Some(7)).unwrap();
    assert_eq!(
        check_attached(&dest, "http://a.example.com").unwrap(),
        ("j1".to_string(), Some(7))
    );
    fs::write(
        dest.join(ATTACHED_NAME),
        br#"{"source":"http://a.example.com"}"#,
    )
    .unwrap();
    assert!(check_attached(&dest, "http://a.example.com").is_err());
}
