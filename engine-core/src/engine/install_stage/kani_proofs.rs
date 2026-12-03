//! Kani harness for the pure install-staging kernel (#2387). See
//! `formal/kani/README.md`.
use super::*;

/// Over every input: staged records are published only by `Commit`,
/// discarded only by `Begin`, never both, and the carried records are
/// withheld exactly by `Begin`/`Continue`. `cover!`s keep the publish and
/// discard branches non-vacuous.
#[kani::proof]
fn install_stage_step_total_and_exact() {
    let stage = match kani::any::<u8>() % 4 {
        0 => InstallStage::Publish,
        1 => InstallStage::Begin,
        2 => InstallStage::Continue,
        _ => InstallStage::Commit,
    };
    let has_staged: bool = kani::any();
    let step = install_step(stage, has_staged);
    assert!(step.publish_staged == (stage == InstallStage::Commit && has_staged));
    assert!(step.discard_staged == (stage == InstallStage::Begin && has_staged));
    assert!(
        step.stage_carried == (stage == InstallStage::Begin || stage == InstallStage::Continue)
    );
    assert!(!(step.publish_staged && step.discard_staged));
    kani::cover!(step.publish_staged);
    kani::cover!(step.discard_staged);
}
