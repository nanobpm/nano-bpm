//! The source runs an older build (#4568).

use std::path::{Path, PathBuf};

use nano_server_storage::handover;

use super::crash::crash_on;
use super::harness::*;
use super::under_load::go_live_under_load;

/// The older build that runs the source in the `cross_release_*` tests.
fn old_bin() -> PathBuf {
    let bin = std::env::var_os("NANO_UPGRADE_OLD_BIN")
        .expect("NANO_UPGRADE_OLD_BIN must name an older server binary that has `standby go-live`");
    PathBuf::from(bin)
}

/// From an older source to this build, under load: exactly one node leads and
/// no acknowledged write is lost.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_go_live_under_load_moves_everything_once() {
    go_live_under_load(&Pair::under_load("cross-load", Some(old_bin())), false);
}

/// The older source dies right before its fence is on disk, and right after.
/// This build does not serve until the older one has proven the fence.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_standby_waits_for_the_older_sources_fence() {
    for (point, fenced) in [("source-before-fence", false), ("source-fenced", true)] {
        let pair = Pair::with_source(&format!("cross-{point}"), Some(old_bin()));
        crash_on(&pair, point, true, fenced);
    }
}

/// The way back from an upgrade: this build gives the lead up, the older
/// source reads its proof, starts again and leads with every write, also after
/// its next restart.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_rollback_returns_the_lead_to_the_older_source() {
    let old = old_bin();
    let pair = Pair::with_source("cross-rollback", Some(old.clone()));
    let mut source = pair.source(&[]);
    let mut acked = create_n(source.port, 5);
    pair.attach();
    add_new(&mut acked, create_n(source.port, 5));
    let (code, _, err) = pair.go_live(&[]);
    assert_eq!(code, 0, "{err}");
    source.restarted();
    is_fenced(source.port);
    source.kill();

    let new_dir = pair.standby_dir();
    for (sub, dir) in [
        ("rollback-release", new_dir.clone()),
        ("rollback-resume", pair.source_dir()),
    ] {
        let (code, _, err) = pair.rollback(sub, &dir, &[]);
        assert_eq!(code, 0, "{sub}: {err}");
    }
    assert_eq!(pair.leaders(), (true, false));
    // Neither build leads on the directory that gave the lead back, and both
    // say it is for that reason (an unstarted standby's attach record also
    // refuses with the same exit code).
    for bin in [None, Some(old.as_path())] {
        let err = refuses_to_serve_with(bin, &new_dir, &[]);
        assert!(
            err.contains("it gave the lead back to its source"),
            "{bin:?}: {err}"
        );
    }

    // The older build's own record, before this build ever reads (and so
    // rewrites) it.
    let older_record = std::fs::read(pair.source_dir().join(handover::HANDOVER_NAME)).unwrap();
    let older = record_json(&pair.source_dir());
    let source = pair.source(&[]);
    holds_all(source.port, &acked);
    add_new(&mut acked, create_n(source.port, 1));
    holds_all(source.port, &acked);
    // The older build recovers its own new write, before this build ever opens
    // the directory. No job was activated yet, so a lock hides none here.
    drop(source);
    let source = pair.source(&[]);
    holds_all(source.port, &acked);
    hands_out_one_job_each(source, &pair.source_dir(), &acked);

    // This build reads the older one's `resumed` record, also without the
    // field that says whether the directory took over. Booting settles the
    // record in this build's format, so each pass restores the older bytes.
    for strip in [false, true] {
        restore_record(&pair.source_dir(), &older_record, strip);
        let source = Node::boot(&pair.source_dir(), &[]);
        holds_all(source.port, &acked);
        // It read the record rather than ignoring it, which would also serve:
        // what it settled names the same handover, with `took_over` explicit.
        let settled = record_json(&pair.source_dir());
        assert_eq!(settled["state"], "resumed", "strip {strip}: {settled}");
        assert_eq!(settled["ticket"], older["ticket"], "strip {strip}");
        assert_eq!(settled["took_over"], false, "strip {strip}: {settled}");
    }
}

/// Each build keeps a source fenced that the other one fenced, also when the
/// record lacks the `took_over` field.
#[test]
#[ignore = "needs NANO_UPGRADE_OLD_BIN (scripts/upgrade-harness.sh go-live-run)"]
fn cross_release_fences_hold_for_the_other_build() {
    let old = Some(old_bin());
    for (writer, reader) in [(&old, &None), (&None, &old)] {
        let pair = Pair::with_source("cross-fence", writer.clone());
        let mut source = pair.source(&[]);
        create_n(source.port, 5);
        pair.attach();
        let (code, _, err) = pair.go_live(&[]);
        assert_eq!(code, 0, "{err}");
        source.restarted();
        source.kill();
        // The writer's own fence, before a reader boot settles it in the
        // reader's format.
        let written = std::fs::read(pair.source_dir().join(handover::HANDOVER_NAME)).unwrap();
        for strip in [false, true] {
            restore_record(&pair.source_dir(), &written, strip);
            let fenced = Node::boot_with(reader.as_deref(), &pair.source_dir(), &[], BUDGET);
            is_fenced(fenced.port);
            drop(fenced);
            assert_eq!(pair.leaders(), (false, true));
        }
    }
}

/// The record in `dir` as it is on disk, without this build's defaults.
fn record_json(dir: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(dir.join(handover::HANDOVER_NAME)).unwrap()).unwrap()
}

/// Puts the record `raw` (as the other build wrote it) back in `dir`; with
/// `strip`, as a build without `took_over` writes it.
fn restore_record(dir: &Path, raw: &[u8], strip: bool) {
    let path = dir.join(handover::HANDOVER_NAME);
    if !strip {
        std::fs::write(&path, raw).unwrap();
        return;
    }
    let mut record: serde_json::Value = serde_json::from_slice(raw).unwrap();
    record.as_object_mut().unwrap().remove("took_over");
    std::fs::write(&path, serde_json::to_vec_pretty(&record).unwrap()).unwrap();
}
