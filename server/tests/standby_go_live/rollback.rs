//! The way back before the new leader's first write.

use std::path::Path;

use nano_server_storage::handover::Record;

use super::harness::*;

/// The no-write rollback: the new node gives the lead up for good, then the
/// old source serves again. Each command is killed before and after its durable
/// step: at most one node can lead then, and running the commands again ends
/// with exactly the old source leading.
#[test]
fn a_rollback_without_writes_returns_the_lead() {
    let pair = Pair::new("rollback");
    // The source was never a standby: its read model may be elsewhere, and
    // after the rollback it still starts with these settings.
    let elsewhere = pair.root.join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let db = elsewhere.join("read-model.sqlite");
    let split = [("NANOBPMN_READ_DB", db.to_str().unwrap())];
    let mut source = pair.source(&split);
    let mut acked = create_n(source.port, 5);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    source.kill();

    let proof = pair.proof();
    let rollback = |sub: &str, dir: &Path, env: &[(&str, &str)]| pair.rollback(sub, dir, env);
    let (new, old) = (pair.standby_dir(), pair.source_dir());
    assert_eq!(
        rollback("rollback-resume", &old, &[]).0,
        1,
        "no release yet"
    );
    let killed = |sub: &str, dir: &Path, point: &str| {
        let (code, out, err) = rollback(sub, dir, &[(CRASH, point)]);
        assert_eq!(code, -1, "{sub} is killed at {point}: {out} {err}");
        assert!(!out.contains("STANDBY_RE"), "{sub} at {point}: {out}");
    };
    // `handover-renamed` hits the first write of a command, which only settles
    // the record it found: the step itself has not happened yet.
    killed("rollback-release", &new, "handover-renamed");
    assert_eq!(pair.leaders(), (false, true));
    killed("rollback-release", &new, "rollback-released");
    assert_eq!(pair.leaders(), (false, false));
    // A release that may not be on disk is not proven to the source.
    let (code, ..) = rollback("rollback-release", &new, &[(CRASH, "handover-unsynced")]);
    assert_eq!((code, proof.exists()), (1, false));
    let (code, _, err) = rollback("rollback-release", &new, &[]);
    assert_eq!(code, 0, "{err}");
    refuses_to_serve(&new, &[]);
    killed("rollback-resume", &old, "handover-renamed");
    assert_eq!(pair.leaders(), (false, false));
    // Killed once the fence is lifted: only the old source can lead, and the
    // documented recovery, both commands again, succeeds and keeps it so.
    killed("rollback-resume", &old, "rollback-resumed");
    let resumed = pair.record(&old);
    assert!(
        matches!(resumed, Some(Record::Resumed { .. })),
        "{resumed:?}"
    );
    assert_eq!(pair.leaders(), (true, false));
    refuses_to_serve(&new, &[]);
    for (sub, dir) in [("rollback-release", &new), ("rollback-resume", &old)] {
        let (code, _, err) = rollback(sub, dir, &[]);
        assert_eq!(code, 0, "{sub} again: {err}");
        assert_eq!(pair.leaders(), (true, false), "after {sub}");
    }
    assert_eq!(pair.record(&old), resumed);
    refuses_to_serve(&new, &[]);
    let source = pair.source(&split);
    add_new(&mut acked, create_n(source.port, 1));
    holds_all(source.port, &acked);
    assert!(!pair.source_dir().join("read-model.sqlite").exists());
}

#[test]
fn a_rollback_after_a_write_is_refused() {
    let pair = Pair::new("rollback-late");
    let source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let mut leader = Node::boot(&pair.standby_dir(), &[]);
    create_n(leader.port, 1);
    leader.kill();
    let (code, _, err) = pair.rollback("rollback-release", &pair.standby_dir(), &[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("would lose"), "{err}");
    assert_eq!(pair.leaders(), (false, true));
}

/// A soft job lock is not in the journal, yet its worker holds the job: the
/// old source would hand the job out again. So it rules the rollback out too.
#[test]
fn a_rollback_after_only_an_activation_is_refused() {
    let pair = Pair::new("rollback-lock");
    let source = pair.source(&[]);
    create_n(source.port, 2);
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    let mut leader = Node::boot(&pair.standby_dir(), &[]);
    assert_eq!(activate(leader.port, 1, 600_000).len(), 1);
    leader.kill();
    let fence = match pair.record(&pair.standby_dir()) {
        Some(Record::Leading { ticket, .. }) => ticket.position,
        other => panic!("{other:?}"),
    };
    let (_, end) = recover_copy(&pair.standby_dir());
    assert_eq!(end.total_events, fence, "the lock itself is not journaled");
    let (code, _, err) = pair.rollback("rollback-release", &pair.standby_dir(), &[]);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("handed out jobs"), "{err}");
    assert_eq!(pair.leaders(), (false, true));
}
