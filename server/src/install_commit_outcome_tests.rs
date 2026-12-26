use nanobpmn_engine_core::InstallStage;

use super::install_commit_outcome;

#[test]
fn a_commit_that_published_nothing_is_a_superseded_unit() {
    let unit = InstallStage::Commit { unit: 5, seq: 1 };
    assert_eq!(install_commit_outcome(unit, &[]).map_err(|e| e.0), Err(409));
    let cleared = [nanobpmn_engine_core::Event::DeploymentInstallStagingCleared {}];
    assert!(install_commit_outcome(unit, &cleared).is_ok());
    // A refused Commit that still drained an unrelated event (any event
    // other than the clear marker) is NOT a published unit.
    let unrelated = [nanobpmn_engine_core::Event::EventGatewayRuntimeActivated { partition: 1 }];
    assert_eq!(
        install_commit_outcome(unit, &unrelated).map_err(|e| e.0),
        Err(409)
    );
    assert!(install_commit_outcome(InstallStage::Publish, &[]).is_ok());
    assert!(install_commit_outcome(InstallStage::Continue { unit: 5, seq: 1 }, &[]).is_ok());
}

/// #2423: a marker-published commit is proven only by ITS unit's
/// `DeploymentInstallCommitted`; a refused one (or a legacy clear) is a
/// superseded unit (409), so the reconciler retries instead of treating
/// the unit as installed.
#[test]
fn a_marked_commit_is_proven_only_by_its_own_marker() {
    use nanobpmn_engine_core::Event;
    let unit = InstallStage::MarkedCommit { unit: 5, seq: 1 };
    assert_eq!(install_commit_outcome(unit, &[]).map_err(|e| e.0), Err(409));
    let cleared = [Event::DeploymentInstallStagingCleared {}];
    assert_eq!(
        install_commit_outcome(unit, &cleared).map_err(|e| e.0),
        Err(409)
    );
    let other = [Event::DeploymentInstallCommitted { unit: 6, seq: 1 }];
    assert_eq!(
        install_commit_outcome(unit, &other).map_err(|e| e.0),
        Err(409)
    );
    let own = [Event::DeploymentInstallCommitted { unit: 5, seq: 1 }];
    assert!(install_commit_outcome(unit, &own).is_ok());
    assert!(install_commit_outcome(InstallStage::MarkedContinue { unit: 5, seq: 1 }, &[]).is_ok());
}
