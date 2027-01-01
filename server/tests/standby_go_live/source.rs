//! What the standby accepts as an answer of its own source, and what it does
//! without one.

use nano_server_storage::handover;
use nano_server_storage::handover::Record;

use super::harness::*;

/// Another source knows nothing of this standby's go-live: its answer must
/// not end one whose own source is already fenced.
#[test]
fn a_go_live_asks_only_its_own_source() {
    let mut pair = Pair::new("own-source");
    let other = Pair::new("other-source");
    let mut source = pair.source(&[(CRASH, "source-fenced")]);
    let _other = other.source(&[]);
    let acked = create_n(source.port, 5);
    pair.attach();
    let go_live = pair.start_go_live(&[]);
    source.died();
    drop(go_live);
    let own = std::mem::replace(&mut pair.internal, other.internal);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("was attached to"), "{err}");
    let record = pair.record(&pair.standby_dir());
    assert!(matches!(record, Some(Record::Applied { .. })), "{record:?}");
    pair.internal = own;
    let _source = pair.source(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader, &pair.standby_dir(), &acked);
}

/// The fence reply is lost, and another data directory answers at the source's
/// own address: an unrelated one, or a restored backup of the source, from
/// before the drain or from between the drain and the fence. None knows
/// whether the source is fenced, so its answer must not discard the ticket
/// that can still prove it.
#[test]
fn another_directory_at_the_sources_address_ends_no_go_live() {
    let pair = Pair::new("replaced");
    let acked = {
        let source = pair.source(&[]);
        create_n(source.port, 5)
    };
    let (backup, unrelated) = (pair.root.join("backup"), pair.root.join("unrelated"));
    std::fs::create_dir_all(&unrelated).unwrap();
    copy_dir(&pair.source_dir(), &backup);
    let mut source = pair.source(&[(CRASH, "source-fenced")]);
    pair.attach();
    let go_live = pair.start_go_live(&[]);
    source.died();
    drop(go_live);
    // The fence is the only write after the drain, so without it this is a
    // backup taken between the two.
    let drained = pair.root.join("drained");
    copy_dir(&pair.source_dir(), &drained);
    std::fs::remove_file(drained.join(handover::HANDOVER_NAME)).unwrap();
    for dir in [&unrelated, &backup, &drained] {
        let _replacement = pair.source_on(dir, &[]);
        let (code, _, err) = pair.go_live(&[]);
        let record = pair.record(&pair.standby_dir());
        assert!(
            matches!(record, Some(Record::Applied { .. })),
            "{}: {record:?} {err}",
            dir.display()
        );
        assert_eq!(code, 5, "{err}");
        assert!(err.contains("does not know whether"), "{err}");
    }
    let _source = pair.source(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    assert_eq!(pair.leaders(), (false, true));
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader, &pair.standby_dir(), &acked);
}

/// An abort is proven also after the source restarted: the standby drops the
/// aborted ticket instead of asking for its fence forever.
#[test]
fn an_abort_outlives_the_source_process() {
    let pair = Pair::new("aborted");
    let mut source = pair.source(&[(DRAIN_TIMEOUT, "3000")]);
    create_n(source.port, 5);
    pair.attach();
    pair.go_live(&[(CRASH, "standby-applied")]);
    let record = pair.record(&pair.standby_dir());
    assert!(matches!(record, Some(Record::Applied { .. })), "{record:?}");
    until("the abort is on disk", || {
        pair.source_dir().join(handover::ABORTS_NAME).exists()
    });
    create_n(source.port, 1);
    source.kill();
    let _source = pair.source(&[]);
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("was aborted"), "{err}");
    assert_eq!(pair.record(&pair.standby_dir()), None);
    assert_eq!(pair.leaders(), (true, false));
}

/// `--source-unreachable` needs the confirmation and a source that is gone.
#[test]
fn an_unreachable_source_needs_a_confirmed_stop() {
    let pair = Pair::new("unreachable");
    let mut source = pair.source(&[]);
    let acked = create_n(source.port, 5);
    pair.attach();
    let go = |extra: &[&str]| {
        let mut args = vec!["--new-leader", LEADER];
        args.extend_from_slice(extra);
        run(pair.command("go-live", &args, &[]))
    };
    let both = ["--source-unreachable", "--confirm-source-stopped"];
    assert_eq!(go(&both[..1]).0, 2, "no confirmation");
    let (code, _, err) = go(&both);
    assert_eq!(code, 1, "the source still answers: {err}");
    assert_eq!(pair.leaders(), (true, false));
    source.kill();
    let (code, _, err) = go(&both);
    assert_eq!(code, 0, "{err}");
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
    hands_out_one_job_each(leader, &pair.standby_dir(), &acked);
}

/// #4895: a source that accepts the connection and never answers ends the
/// go-live, the follow and the attach with an error; none waits forever.
#[test]
fn a_source_that_never_answers_ends_the_go_live() {
    let pair = Pair::new("silent-source");
    let source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    let pid = i32::try_from(source.child.as_ref().unwrap().id()).unwrap();
    // Frozen, its kernel still accepts connections. Killed at the end.
    // SAFETY: signals the child this test owns, which is not reaped yet.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
    let hook = [(CRASH, "standby-short-silence")];
    for (code, _, err) in [
        pair.go_live(&hook),
        run(pair.command("follow", &["--until-caught-up"], &hook)),
        run(pair.command("attach", &[], &hook)),
    ] {
        assert_eq!(code, 1, "{err}");
        assert!(err.contains("the source did not answer"), "{err}");
    }
    assert_eq!(pair.leaders(), (true, false));
}
