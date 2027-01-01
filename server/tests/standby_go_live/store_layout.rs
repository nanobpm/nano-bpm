//! A node serves only the stores it took over, and shares none.

use nano_server_storage::basecopy_transfer;
use nano_server_storage::handover::Record;

use super::harness::*;

/// Two single nodes never write one history archive directory.
#[test]
fn two_nodes_never_share_an_archive() {
    let pair = Pair::new("archive");
    let archive = pair.root.join("archive");
    let env = [("NANOBPMN_HISTORY_ARCHIVE_DIR", archive.to_str().unwrap())];
    let (one, two) = (pair.root.join("one"), pair.root.join("two"));
    std::fs::create_dir_all(&one).unwrap();
    std::fs::create_dir_all(&two).unwrap();
    let first = Node::boot(&one, &env);
    let second = Node::spawn(None, &two, &env);
    until("the second node refuses to start", || {
        second.exited().is_some()
    });
    assert_eq!(second.exited().unwrap().code(), Some(2));
    drop(first);
    Node::boot(&two, &env);
}

/// Settings under which a server opens other stores than the one-partition,
/// segmented ones that a go-live leaves.
const OTHER_LAYOUTS: [&[(&str, &str)]; 3] = [
    &[("NANOBPMN_JOURNAL_SEGMENTED", "0")],
    &[("NANOBPMN_PARTITIONS", "2")],
    &[
        ("NANOBPMN_NODES", "http://127.0.0.1:1,http://127.0.0.1:2"),
        ("NANOBPMN_NODE_ID", "0"),
    ],
];

/// `--serve` hands its settings to the new server. Settings that would open
/// other stores stop every go-live, first or resumed, planned or without the
/// source, before anything is asked of the source or recorded.
#[test]
fn a_go_live_with_another_store_layout_is_refused() {
    let pair = Pair::new("layout");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 5);
    pair.attach();
    let standby = pair.standby_dir();
    let gone = ["--source-unreachable", "--confirm-source-stopped"];
    let refused = |extra: &[&str]| {
        let before = tree(&standby);
        for env in OTHER_LAYOUTS {
            let args = [
                &["--new-leader", LEADER, "--ready-ms", "50", "--serve"],
                extra,
            ]
            .concat();
            let (code, out, err) = run(pair.command("go-live", &args, env));
            assert_eq!(code, 2, "{env:?}: {out} {err}");
            assert!(err.contains(env[0].0), "{env:?}: {err}");
            assert!(!out.contains("STANDBY_DRAINED"), "{out}");
            assert!(before == tree(&standby), "{env:?} changed the standby");
        }
    };
    refused(&[]);
    add_new(&mut acked, create_n(source.port, 1));
    assert_eq!(pair.leaders(), (true, false));

    // Resumed, with the source's fence unknown and then proven.
    pair.go_live(&[(CRASH, "standby-applied")]);
    assert!(matches!(
        pair.record(&standby),
        Some(Record::Applied { .. })
    ));
    refused(&[]);
    // The first run only learns that the source serves on, and tails again.
    let died = (0..3).any(|_| pair.go_live(&[(CRASH, "standby-fence-proof")]).0 == -1);
    assert!(died, "the go-live reached the fence proof");
    assert!(matches!(
        pair.record(&standby),
        Some(Record::FenceProof { .. })
    ));
    refused(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    let leader = Node::boot(&standby, &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader, &standby, &acked);
    drop(source);

    let pair = Pair::new("layout-gone");
    let mut source = pair.source(&[]);
    create_n(source.port, 1);
    pair.attach();
    source.kill();
    let standby = pair.standby_dir();
    for env in OTHER_LAYOUTS {
        let args = [&["--new-leader", LEADER][..], &gone].concat();
        let (code, _, err) = run(pair.command("go-live", &args, env));
        assert_eq!(code, 2, "{env:?}: {err}");
        assert_eq!(pair.record(&standby), None);
    }
}

/// An attach that still runs may change what the checks of a go-live read, so
/// they come after the lock it holds (#4548).
#[test]
fn a_go_live_checks_nothing_while_an_attach_runs() {
    let pair = Pair::new("locked");
    let _source = pair.source(&[]);
    pair.attach();
    let attaching = basecopy_transfer::lock_data_dir(&pair.standby_dir()).unwrap();
    let args = ["--new-leader", LEADER, "--ready-ms", "50"];
    let go_live = || run(pair.command("go-live", &args, OTHER_LAYOUTS[0]));
    let (code, _, err) = go_live();
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("already in use"), "{err}");
    drop(attaching);
    assert_eq!(go_live().0, 2);
    assert_eq!(pair.leaders(), (true, false));
}

/// The server may start later, with other settings than the go-live had. One
/// that would open other stores than the handed-over ones is refused and
/// changes nothing, so correcting the setting is enough.
#[test]
fn a_new_leader_starts_only_on_the_stores_it_took_over() {
    let pair = Pair::new("layout-start");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 20);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    let dir = pair.standby_dir();
    let elsewhere = pair.root.join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let db = elsewhere.join("read-model.sqlite");
    let split = [("NANOBPMN_READ_DB", db.to_str().unwrap())];
    let refused = || {
        let before = tree(&dir);
        for env in OTHER_LAYOUTS.into_iter().chain([&split[..]]) {
            refuses_to_serve(&dir, env);
            assert!(before == tree(&dir), "{env:?} changed the directory");
        }
    };
    // Before its first start, and after it served.
    refused();
    let mut leader = Node::boot(&dir, &[]);
    holds_all(leader.port, &acked);
    add_new(&mut acked, create_n(leader.port, 1));
    leader.kill();
    refused();
    let leader = Node::boot(&dir, &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader, &dir, &acked);
}

/// A new leader that hands over again and gets the lead back still holds only
/// the stores it once took over (A to B, B to C, back to B).
#[test]
fn a_former_standby_keeps_its_stores_through_a_later_rollback() {
    let first = Pair::new("chain");
    let mut a = first.source(&[]);
    let mut acked = create_n(a.port, 20);
    first.attach();
    let (code, _, err) = first.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    a.restarted();
    a.kill();

    let b_dir = first.standby_dir();
    let second = Pair::new("chain-next");
    let mut b = second.source_on(&b_dir, &[]);
    add_new(&mut acked, create_n(b.port, 1));
    second.attach();
    let (code, _, err) = second.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    b.restarted();
    b.kill();
    for (sub, dir) in [
        ("rollback-release", second.standby_dir()),
        ("rollback-resume", b_dir.clone()),
    ] {
        let (code, _, err) = second.rollback(sub, &dir, &[]);
        assert_eq!(code, 0, "{sub}: {err}");
    }

    let db = second.root.join("read-model.sqlite");
    let split = [("NANOBPMN_READ_DB", db.to_str().unwrap())];
    let before = tree(&b_dir);
    for env in OTHER_LAYOUTS.into_iter().chain([&split[..]]) {
        refuses_to_serve(&b_dir, env);
        assert!(before == tree(&b_dir), "{env:?} changed the directory");
    }
    let b = Node::boot(&b_dir, &[]);
    holds_all(b.port, &acked);
    hands_out_one_job_each(b, &b_dir, &acked);
}

/// #4548: a node that took over without a local document store keeps one
/// elsewhere; after it handed that over and got the lead back, it still starts
/// on it (A without documents to B, B to C with documents, back to B).
#[test]
fn a_former_standby_keeps_its_own_document_store_through_a_later_rollback() {
    let first = Pair::new("chain-documents");
    let mut a = first.source(&[]);
    create_n(a.port, 2);
    first.attach();
    let (code, _, err) = first.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    a.restarted();
    a.kill();

    let b_dir = first.standby_dir();
    let second = Pair::new("chain-documents-next");
    let (elsewhere, theirs) = stores(&second);
    let mut b = second.source_on(&b_dir, &local(&elsewhere));
    let mut known = Known::new();
    put(b.port, &mut known, "a", "content a");
    second.attach();
    let (code, _, err) = second.go_live(&local(&theirs));
    assert_eq!(code, 0, "{err}");
    b.restarted();
    b.kill();
    for (sub, dir) in [
        ("rollback-release", second.standby_dir()),
        ("rollback-resume", b_dir.clone()),
    ] {
        let (code, _, err) = second.rollback(sub, &dir, &[]);
        assert_eq!(code, 0, "{sub}: {err}");
    }

    assert!(!b_dir.join("external/documents").exists());
    let b = Node::boot(&b_dir, &local(&elsewhere));
    serves_documents(b.port, &known);
}
