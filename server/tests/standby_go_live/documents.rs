//! A go-live hands over a local document store (#4548).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use super::harness::*;

/// #4548: uploads, deletions and same-id replacements go on through the
/// go-live. The new leader holds exactly the source's documents, among them
/// every acknowledged change.
#[test]
fn a_go_live_under_load_moves_every_document() {
    let pair = Pair::under_load("documents-load", None);
    let (ours, theirs) = stores(&pair);
    let mut source = pair.source(&local(&ours));
    create_n(source.port, 2);
    let mut known = Known::new();
    put(source.port, &mut known, "early", "before the copy");
    put(source.port, &mut known, "gone", "deleted after the copy");
    pair.attach();
    remove(source.port, &mut known, "gone");
    let stop = Arc::new(AtomicBool::new(false));
    let pace = Pace::new();
    pace.limit();
    let writers: Vec<_> = (0..3)
        .map(|w| {
            let (port, stop, pace) = (source.port, Arc::clone(&stop), Arc::clone(&pace));
            // Written before the pace applies, so that every admitted turn of
            // this writer replaces it, however late its first turn comes.
            let reused = format!("reused-{w}");
            let mut known = Known::new();
            put(port, &mut known, &reused, "before the go-live");
            std::thread::spawn(move || {
                for n in 0.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    if !pace.admits() {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    // One id is reused, the others are new.
                    for id in [reused.clone(), format!("new-{w}-{n}")] {
                        if id == reused {
                            match delete_document(port, &id) {
                                Some(204) => known.insert(id.clone(), None),
                                // Only after an unanswered or refused change.
                                Some(404) => {
                                    let kept = matches!(known.get(&id), Some(Some(_)));
                                    assert!(!kept, "{id} is not there to be replaced");
                                    None
                                }
                                Some(_) => continue,
                                // No answer: either may be true.
                                None => known.remove(&id),
                            };
                        }
                        let content = format!("content {w} {n}");
                        match upload(port, &id, &content) {
                            Some((201, _)) => known.insert(id, Some(content)),
                            Some(_) => continue,
                            None => known.remove(&id),
                        };
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                known
            })
        })
        .collect();
    let (code, _, err) = pair.go_live_under_load(&pace, &local(&theirs));
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        known.extend(w.join().unwrap());
    }
    assert_eq!(code, 0, "go-live: {err}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(upload(source.port, "late", "x").unwrap().0, 503);
    let files = document_files(Path::new(&ours));
    assert!(files.len() > 10, "documents were written under load");
    assert!(files == document_files(Path::new(&theirs)), "the same");
    let mut leader = Node::boot(&pair.standby_dir(), &local(&theirs));
    serves_documents(leader.port, &known);
    put(leader.port, &mut known, "gone", "a reused id");
    leader.kill();
    let leader = Node::boot(&pair.standby_dir(), &local(&theirs));
    serves_documents(leader.port, &known);
}

/// The drain pauses document changes, not reads, and its end lifts the pause.
#[test]
fn an_aborted_go_live_takes_documents_again() {
    let pair = Pair::new("documents-abort");
    let (ours, theirs) = stores(&pair);
    let mut env = local(&ours).to_vec();
    env.push((DRAIN_TIMEOUT, "4000"));
    let source = pair.source(&env);
    let mut known = Known::new();
    put(source.port, &mut known, "kept", "kept content");
    pair.attach();
    let mut settings = local(&theirs).to_vec();
    settings.push((CRASH, "standby-applied"));
    assert_eq!(pair.go_live(&settings).0, -1);
    let (status, raw) = upload(source.port, "paused", "x").unwrap();
    assert_eq!(status, 503, "{raw}");
    assert!(raw.to_lowercase().contains("retry-after"), "{raw}");
    assert_eq!(delete_document(source.port, "kept"), Some(503));
    serves_documents(source.port, &known);
    until("the source takes documents again", || {
        upload(source.port, "paused", "x").unwrap().0 == 201
    });
    remove(source.port, &mut known, "kept");
    let mut code = 1;
    for _ in 0..3 {
        code = pair.go_live(&local(&theirs)).0;
        if code == 0 {
            break;
        }
    }
    assert_eq!(code, 0);
    let leader = Node::boot(&pair.standby_dir(), &local(&theirs));
    known.insert("paused".into(), Some("x".into()));
    serves_documents(leader.port, &known);
}

/// A new leader with another document store would answer 404 for every
/// document. The go-live refuses it before the source is asked for anything,
/// and so does a later start.
#[test]
fn a_new_leader_serves_the_documents_it_took_over_or_nothing() {
    let pair = Pair::new("documents-config");
    let (ours, theirs) = stores(&pair);
    let mut source = pair.source(&local(&ours));
    let mut known = Known::new();
    put(source.port, &mut known, "a", "content a");
    pair.attach();
    let elsewhere = pair.root.join("elsewhere");
    let elsewhere = local(elsewhere.to_str().unwrap());
    for env in [&[][..], &elsewhere] {
        let (code, out, err) = pair.go_live(env);
        assert_eq!(code, 2, "{err}");
        assert!(err.contains("NANOBPM_DOCUMENT_STORE_PATH"), "{err}");
        assert!(!out.contains("STANDBY_DRAINED"), "{out}");
    }
    assert_eq!(pair.leaders(), (true, false));
    put(source.port, &mut known, "b", "content b");
    let (code, _, err) = pair.go_live(&local(&theirs));
    assert_eq!(code, 0, "{err}");
    source.restarted();
    for env in [&[][..], &elsewhere] {
        refuses_to_serve(&pair.standby_dir(), env);
    }
    needs_its_documents(&pair, &known);
}

/// A leader whose document directory was moved away does not start, whatever
/// store is configured, and does not put an empty one there. With the
/// directory back it serves `known`.
fn needs_its_documents(pair: &Pair, known: &Known) {
    let theirs = stores(pair).1;
    let (own, aside) = (Path::new(&theirs), pair.root.join("aside"));
    std::fs::rename(own, &aside).unwrap();
    let configured = local(&theirs);
    // Twice: the first start must not make the second one pass.
    for env in [&configured[..], &configured, &[]] {
        refuses_to_serve(&pair.standby_dir(), env);
        assert!(!own.exists(), "a refused start created the store");
    }
    std::fs::rename(&aside, own).unwrap();
    let leader = Node::boot(&pair.standby_dir(), &configured);
    serves_documents(leader.port, known);
}

/// The new leader's documents do not reach the old source, so the first
/// change ends the way back. Reading them does not.
#[test]
fn a_rollback_after_a_document_change_is_refused() {
    for change in ["none", "upload", "delete"] {
        let pair = Pair::new("documents-rollback");
        let (ours, theirs) = stores(&pair);
        let mut source = pair.source(&local(&ours));
        let mut known = Known::new();
        put(source.port, &mut known, "a", "content a");
        pair.attach();
        let (code, _, err) = pair.go_live(&local(&theirs));
        assert_eq!(code, 0, "{err}");
        source.restarted();
        source.kill();
        let mut leader = Node::boot(&pair.standby_dir(), &local(&theirs));
        serves_documents(leader.port, &known);
        match change {
            "upload" => put(leader.port, &mut known, "b", "content b"),
            "delete" => remove(leader.port, &mut known, "a"),
            _ => assert_eq!(delete_document(leader.port, "unknown"), Some(404)),
        }
        leader.kill();
        let (code, _, err) = pair.rollback("rollback-release", &pair.standby_dir(), &[]);
        if change == "none" {
            assert_eq!(code, 0, "{err}");
            let (code, _, err) = pair.rollback("rollback-resume", &pair.source_dir(), &[]);
            assert_eq!(code, 0, "{err}");
            let source = pair.source(&local(&ours));
            put(source.port, &mut known, "c", "content c");
            serves_documents(source.port, &known);
        } else {
            assert_eq!(code, 1, "{change}: {err}");
            assert!(err.contains("changed documents"), "{err}");
            assert_eq!(pair.leaders(), (false, true));
        }
    }
}

/// Documents that differ stop the go-live, with the source serving on:
/// damaged content before the drain, anything else at the fence.
#[test]
fn a_standby_with_other_documents_does_not_lead() {
    for (file, damage, why) in [
        ("a.bin", "content X", "content hash"),
        ("a.json", "", "set of documents differs"),
    ] {
        let pair = Pair::new("documents-differ");
        let (ours, theirs) = stores(&pair);
        let source = pair.source(&local(&ours));
        let mut known = Known::new();
        put(source.port, &mut known, "a", "content a");
        pair.attach();
        let path = Path::new(&theirs).join(file);
        let old = std::fs::read_to_string(&path).unwrap();
        let new = if damage.is_empty() {
            old.replace("a.txt", "z.txt")
        } else {
            damage.to_string()
        };
        assert_ne!(old, new);
        // Not in place: the file may be a link.
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, new).unwrap();
        let (code, out, err) = pair.go_live(&local(&theirs));
        assert_eq!(code, 1, "{err}");
        assert!(err.contains(why), "{err}");
        assert_eq!(out.contains("STANDBY_DRAINED"), damage.is_empty(), "{out}");
        assert_eq!(pair.leaders(), (true, false));
        put(source.port, &mut known, "b", "content b");
    }
}

const WITHOUT_SOURCE: [&str; 4] = [
    "--new-leader",
    LEADER,
    "--source-unreachable",
    "--confirm-source-stopped",
];

/// Without the source, the standby leads with the documents it received, and
/// needs them at every later start; an empty store is one too.
#[test]
fn a_go_live_without_the_source_keeps_the_documents() {
    for documents in [&["a"][..], &[]] {
        let pair = Pair::new("documents-unreachable");
        let (ours, theirs) = stores(&pair);
        let mut source = pair.source(&local(&ours));
        let mut known = Known::new();
        for id in documents {
            put(source.port, &mut known, id, "content");
        }
        pair.attach();
        source.kill();
        let (code, _, err) = run(pair.command("go-live", &WITHOUT_SOURCE, &[]));
        assert_eq!(code, 2, "{err}");
        let (code, _, err) = run(pair.command("go-live", &WITHOUT_SOURCE, &local(&theirs)));
        assert_eq!(code, 0, "{err}");
        needs_its_documents(&pair, &known);
    }
}

/// A standby whose document directory is gone lost the documents it received:
/// no command puts an empty one there, so none leads without them.
#[test]
fn a_standby_without_its_document_directory_does_not_lead() {
    for documents in [&["a"][..], &[]] {
        let pair = Pair::new("documents-gone");
        let (ours, theirs) = stores(&pair);
        let own = Path::new(&theirs);
        let mut source = pair.source(&local(&ours));
        let mut known = Known::new();
        for id in documents {
            put(source.port, &mut known, id, "content");
        }
        pair.attach();
        assert!(
            own.exists(),
            "an attach creates the store, also an empty one"
        );
        std::fs::remove_dir_all(own).unwrap();
        // A change the follower would apply.
        put(source.port, &mut known, "later", "later content");
        let refused = |(code, out, err): (i32, String, String)| {
            assert_eq!(code, 1, "{err}");
            assert!(err.contains("is missing"), "{err}");
            assert!(!out.contains("STANDBY_DRAINED"), "{out}");
            assert!(!own.exists());
        };
        refused(run(pair.command("follow", &["--until-caught-up"], &[])));
        refused(pair.go_live(&local(&theirs)));
        // Nor does a server started there by mistake.
        refuses_to_serve(&pair.standby_dir(), &local(&theirs));
        assert!(!own.exists());
        source.kill();
        refused(run(pair.command(
            "go-live",
            &WITHOUT_SOURCE,
            &local(&theirs),
        )));
        assert_eq!(pair.leaders(), (true, false));
    }
}
