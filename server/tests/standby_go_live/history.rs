//! The history of both sides is equal at the fence, and retention does not
//! disturb the comparison.

use std::path::Path;
use std::time::Duration;

use super::harness::*;

/// History that differs on the standby stops the go-live before the fence:
/// the source names the table and serves on. A fresh attach goes live.
#[test]
fn a_changed_or_missing_history_row_stops_the_go_live() {
    let drifts = [
        (
            "UPDATE process_instances SET start_date_ms = start_date_ms + 1 \
             WHERE key = (SELECT MAX(key) FROM process_instances)",
            "process_instances",
        ),
        (
            "DELETE FROM jobs WHERE key = (SELECT MAX(key) FROM jobs)",
            "jobs",
        ),
    ];
    let pair = Pair::new("drift");
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 5);
    for (drift, table) in drifts {
        pair.attach();
        // The row that differs arrives by the tail, not with the base copy.
        acked.extend(create_n(source.port, 3));
        let (code, _, err) = run(pair.command("follow", &["--until-caught-up"], &[]));
        assert_eq!(code, 0, "follow: {err}");
        let db = rusqlite::Connection::open(pair.standby_dir().join("read-model.sqlite")).unwrap();
        assert_eq!(db.execute(drift, []).unwrap(), 1);
        drop(db);

        let (code, out, err) = pair.go_live(&[]);
        assert_eq!(code, 1, "{out}{err}");
        assert!(
            err.contains(&format!("history differs in {table} at the fence")),
            "{err}"
        );
        assert_eq!(pair.leaders(), (true, false));
        assert_eq!(pair.record(&pair.source_dir()), None, "nothing was fenced");
        acked.extend(create_n(source.port, 1));
        std::fs::remove_dir_all(pair.standby_dir()).unwrap();
    }
    pair.attach();
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    let leader = Node::boot(&pair.standby_dir(), &[]);
    holds_all(leader.port, &acked);
}

/// Instances the source's retention took after the base copy are no
/// difference, although the standby still has them.
#[test]
fn history_the_source_evicted_does_not_stop_the_go_live() {
    let pair = Pair::new("evicted");
    let keep = [("NANOBPMN_HISTORY_MAX_INSTANCES", "4")];
    let mut source = pair.source(&keep);
    // How many instances the node holds, of those up to `key`.
    let count = |dir: &Path, key: i64| {
        let db = dir.join("read-model.sqlite");
        let db =
            rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .unwrap();
        db.query_row(
            "SELECT COUNT(*), COALESCE(MAX(key), 0) FROM process_instances WHERE key <= ?1",
            [key],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    let work = |n: usize| {
        create_n(source.port, n);
        for (job, _) in activate(source.port, n, 600_000) {
            assert_eq!(complete(source.port, &job), Some(204));
        }
    };
    work(4);
    pair.attach();
    let (copied, last) = count(&pair.standby_dir(), i64::MAX);
    assert_eq!(copied, 4);
    // The fixed cap runs once per 64 completed instances.
    work(80);
    until("retention evicts the copied instances", || {
        count(&pair.source_dir(), last).0 == 0
    });
    let (code, _, err) = pair.go_live(&keep);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(count(&pair.standby_dir(), last).0, copied);
}

/// The source's retention waits until the go-live is fenced or over, not only
/// until the write pause: it would delete history that both sides compare.
#[test]
fn retention_waits_through_the_write_pause() {
    let pair = Pair::new("held");
    let keep = [
        ("NANOBPMN_HISTORY_RETENTION", "drop"),
        ("NANOBPMN_HISTORY_RETENTION_MB", "8"),
    ];
    let source = pair.source(&keep);
    create_n(source.port, 5);
    for (job, _) in activate(source.port, 5, 600_000) {
        assert_eq!(complete(source.port, &job), Some(204));
    }
    pair.attach();
    // The source stays paused: its standby dies before it asks for the fence.
    let env = [&keep[..], &[(CRASH, "standby-applied")]].concat();
    let (code, _, err) = pair.go_live(&env);
    assert_eq!(code, -1, "killed, {err}");

    let db = rusqlite::Connection::open(pair.source_dir().join("read-model.sqlite")).unwrap();
    db.busy_timeout(BUDGET).unwrap();
    let count = || -> i64 {
        db.query_row("SELECT COUNT(*) FROM process_instances", [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(count(), 5);
    // Past the budget, which the pruner checks every 200 ms.
    db.execute_batch(
        "CREATE TABLE test_ballast (b BLOB); INSERT INTO test_ballast VALUES (zeroblob(16777216));",
    )
    .unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(count(), 5, "retention ran before the fence");

    // The restarted standby has no totals, which ends this go-live.
    let (code, _, err) = pair.go_live(&keep);
    assert_eq!(code, 1, "{err}");
    assert!(err.contains("restarted before the fence"), "{err}");
    until("retention runs again", || count() == 0);
    assert_eq!(pair.leaders(), (true, false));
}

/// #4339, retention: settings changed on one node only are refused before the
/// source pauses anything, whichever side changed.
#[test]
fn a_go_live_with_other_retention_settings_is_refused() {
    let pair = Pair::new("retention");
    let keep = [("NANOBPMN_HISTORY_MAX_INSTANCES", "1000")];
    let mut source = pair.source(&keep);
    create_n(source.port, 1);
    pair.attach();
    let drop = [
        ("NANOBPMN_HISTORY_RETENTION", "drop"),
        ("NANOBPMN_HISTORY_RETENTION_MB", "1"),
    ];
    for (env, standby) in [(&drop[..], "drop, 1 MiB"), (&[], "off")] {
        let (code, out, err) = pair.go_live(env);
        assert_eq!(code, 1, "{err}");
        let why = format!("source: fixed, 1000 instances; standby: {standby}");
        assert!(err.contains(&why), "{err}");
        assert!(!out.contains("STANDBY_DRAINED"), "nothing was paused");
        assert_eq!(pair.leaders(), (true, false));
        create_n(source.port, 1);
    }
    // #4770: the server that should lead would refuse to start with these.
    for age in ["30", "30d"] {
        let env = [&keep[..], &[("NANOBPMN_HISTORY_MAX_AGE", age)]].concat();
        let (code, out, err) = pair.go_live(&env);
        assert_eq!(code, 2, "{err}");
        assert!(err.contains("NANOBPMN_HISTORY_MAX_AGE"), "{err}");
        assert!(!out.contains("STANDBY_DRAINED"), "nothing was paused");
        assert_eq!(pair.leaders(), (true, false));
    }
    // The split is refused before it changes the copy: without it, the same
    // copy goes live.
    let split = [
        ("NANOBPMN_HISTORY_SPLIT", "1"),
        ("NANOBPMN_HISTORY_MAX_AGE", "30d"),
    ];
    let (code, out, err) = pair.go_live(&[&keep[..], &split].concat());
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("unset NANOBPMN_HISTORY_SPLIT"), "{err}");
    assert!(!out.contains("STANDBY_DRAINED"), "nothing was paused");
    let (code, _, err) = pair.go_live(&keep);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    assert_eq!(pair.leaders(), (false, true));
}
