use super::*;

fn stages(unit: u64) -> [InstallStage; 4] {
    [
        InstallStage::Publish,
        InstallStage::Begin { unit },
        InstallStage::Continue { unit },
        InstallStage::Commit { unit },
    ]
}

/// Exhaustive over every input (two units): only a matching `Commit`
/// publishes staged records, only `Begin` discards, a mismatched
/// `Continue`/`Commit` does nothing, and only `Publish`/matching `Commit`
/// publish the carried records.
#[test]
fn install_step_is_exact_over_every_input() {
    for unit in [1u64, 2] {
        for stage in stages(unit) {
            for has_staged in [false, true] {
                for staged_unit in [0u64, 1, 2] {
                    let step = install_step(stage, has_staged, staged_unit);
                    let matches = has_staged && staged_unit == unit;
                    let commit = matches!(stage, InstallStage::Commit { .. });
                    assert_eq!(
                        step.stage_carried,
                        matches!(stage, InstallStage::Begin { .. })
                            || (matches!(stage, InstallStage::Continue { .. }) && matches)
                    );
                    assert_eq!(step.publish_staged, commit && matches);
                    assert_eq!(
                        step.publish_carried,
                        stage == InstallStage::Publish || (commit && matches)
                    );
                    assert_eq!(
                        step.discard_staged,
                        matches!(stage, InstallStage::Begin { .. }) && has_staged
                    );
                    assert!(!(step.publish_staged && step.discard_staged));
                    assert!(!(step.stage_carried && step.publish_carried));
                }
            }
        }
    }
}

/// The interleaving from the #2387 adversarial review: Begin(A), Begin(B),
/// Continue(A), Commit(B) never stages or publishes any of A.
#[test]
fn a_foreign_unit_neither_stages_nor_publishes() {
    let (a, b) = (1, 2);
    assert!(!install_step(InstallStage::Continue { unit: a }, true, b).stage_carried);
    let commit_a = install_step(InstallStage::Commit { unit: a }, true, b);
    assert!(!commit_a.publish_staged && !commit_a.publish_carried);
    assert!(install_step(InstallStage::Commit { unit: b }, true, b).publish_staged);
}

#[test]
fn publish_is_the_default_stage() {
    assert_eq!(InstallStage::default(), InstallStage::Publish);
    assert!(InstallStage::Publish.is_publish());
    assert!(!InstallStage::Commit { unit: 1 }.is_publish());
    assert_eq!(InstallStage::Continue { unit: 7 }.unit(), 7);
    assert_eq!(InstallStage::Publish.unit(), 0);
}
