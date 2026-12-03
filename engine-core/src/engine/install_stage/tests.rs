use super::*;

const STAGES: [InstallStage; 4] = [
    InstallStage::Publish,
    InstallStage::Begin,
    InstallStage::Continue,
    InstallStage::Commit,
];

/// Exhaustive over every input: a step never both stages and publishes the
/// carried records' predecessors, only `Commit` publishes staged records,
/// and only `Begin`/`Continue` withhold the carried records.
#[test]
fn install_step_is_exact_over_every_input() {
    for stage in STAGES {
        for has_staged in [false, true] {
            let step = install_step(stage, has_staged);
            assert_eq!(
                step.stage_carried,
                matches!(stage, InstallStage::Begin | InstallStage::Continue)
            );
            assert_eq!(
                step.publish_staged,
                stage == InstallStage::Commit && has_staged
            );
            assert_eq!(
                step.discard_staged,
                stage == InstallStage::Begin && has_staged
            );
            assert!(!(step.publish_staged && step.discard_staged));
        }
    }
}

#[test]
fn publish_is_the_default_stage() {
    assert_eq!(InstallStage::default(), InstallStage::Publish);
    assert!(InstallStage::Publish.is_publish());
    assert!(!InstallStage::Commit.is_publish());
}
