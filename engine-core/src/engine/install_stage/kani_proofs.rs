//! Kani harness for the pure install-staging kernel (#2387). See
//! `formal/kani/README.md`.
use super::*;

/// Over every input: staged records are published only by a `Commit` of the
/// staged unit, discarded only by `Begin`, never both; a `Continue`/`Commit`
/// of a foreign unit does nothing; carried records are published only by
/// `Publish` or a matching `Commit`. `cover!`s keep the branches non-vacuous.
#[kani::proof]
fn install_stage_step_total_and_exact() {
    let unit: u64 = kani::any();
    let stage = match kani::any::<u8>() % 4 {
        0 => InstallStage::Publish,
        1 => InstallStage::Begin { unit },
        2 => InstallStage::Continue { unit },
        _ => InstallStage::Commit { unit },
    };
    let has_staged: bool = kani::any();
    let staged_unit: u64 = kani::any();
    let step = install_step(stage, has_staged, staged_unit);
    let matches = has_staged && staged_unit == unit;
    let commit = matches!(stage, InstallStage::Commit { .. });
    let begin = matches!(stage, InstallStage::Begin { .. });
    let cont = matches!(stage, InstallStage::Continue { .. });
    assert!(step.publish_staged == (commit && matches));
    assert!(step.discard_staged == (begin && has_staged));
    assert!(step.stage_carried == (begin || (cont && matches)));
    assert!(step.publish_carried == (stage == InstallStage::Publish || (commit && matches)));
    assert!(!(step.publish_staged && step.discard_staged));
    assert!(!(step.stage_carried && step.publish_carried));
    kani::cover!(step.publish_staged);
    kani::cover!(step.discard_staged);
    kani::cover!(commit && !matches && has_staged);
}
