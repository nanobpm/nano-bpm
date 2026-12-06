//! Kani harness for the pure install-staging kernel (#2387). See
//! `formal/kani/README.md`.
use super::*;

/// Over every input: staged records are published only by a `Commit` of the
/// staged unit, discarded only by `Begin`, never both; a `Continue`/`Commit`
/// that is not the staged unit's next batch does nothing, nor does a
/// `Begin` of the staged unit; carried records are published only by
/// `Publish` or a matching `Commit`. `cover!`s keep the branches non-vacuous.
#[kani::proof]
fn install_stage_step_total_and_exact() {
    let unit: u64 = kani::any();
    let seq: u64 = kani::any();
    let stage = match kani::any::<u8>() % 7 {
        0 => InstallStage::Publish,
        1 => InstallStage::Begin { unit },
        2 => InstallStage::Continue { unit, seq },
        3 => InstallStage::Commit { unit, seq },
        4 => InstallStage::MarkedBegin { unit },
        5 => InstallStage::MarkedContinue { unit, seq },
        _ => InstallStage::MarkedCommit { unit, seq },
    };
    let has_staged: bool = kani::any();
    let staged_unit: u64 = kani::any();
    let staged_seq: u64 = kani::any();
    let staged_marked: bool = kani::any();
    let step = install_step(stage, has_staged, staged_unit, staged_seq, staged_marked);
    let same = has_staged && staged_unit == unit;
    let matches =
        same && stage.is_marked() == staged_marked && staged_seq.checked_add(1) == Some(seq);
    let commit = matches!(
        stage,
        InstallStage::Commit { .. } | InstallStage::MarkedCommit { .. }
    );
    let begin = matches!(
        stage,
        InstallStage::Begin { .. } | InstallStage::MarkedBegin { .. }
    );
    let cont = matches!(
        stage,
        InstallStage::Continue { .. } | InstallStage::MarkedContinue { .. }
    );
    assert!(step.publish_staged == (commit && matches));
    assert!(step.discard_staged == (begin && has_staged && !same));
    assert!(step.stage_carried == ((begin && !same) || (cont && matches)));
    assert!(step.publish_carried == (stage == InstallStage::Publish || (commit && matches)));
    assert!(!(step.publish_staged && step.discard_staged));
    assert!(!(step.stage_carried && step.publish_carried));
    kani::cover!(step.publish_staged);
    kani::cover!(step.discard_staged);
    kani::cover!(commit && !matches && has_staged);
    kani::cover!(begin && same);
    kani::cover!(step.publish_staged && stage.is_marked());
}

/// The staged-unit byte bound (#2387) is total and exact: it never
/// overflows and admits a total iff it is within the bound.
#[kani::proof]
fn install_stage_staged_total_fits_exact() {
    let staged: u64 = kani::any();
    let carried: u64 = kani::any();
    let fits = staged_total_fits(staged, carried);
    assert!(fits == (staged as u128 + carried as u128 <= MAX_STAGED_INSTALL_BYTES as u128));
    kani::cover!(fits);
    kani::cover!(!fits && staged.checked_add(carried).is_some());
}
