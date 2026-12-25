//! Replicated exporting phase (#3276, Zeebe `pauseExporting` /
//! `resumeExporting`).
use super::*;
use crate::ExportingPhase;

#[test]
fn set_exporting_phase_is_idempotent_and_survives_replay_and_snapshot() {
    let mut engine = Engine::new();
    assert_eq!(engine.exporting_phase(), ExportingPhase::Exporting);
    let mut journal = Vec::new();

    // Resuming an exporting partition is a no-op.
    let noop = engine
        .apply_command(Command::SetExportingPhase {
            phase: ExportingPhase::Exporting,
            revision: 0,
        })
        .unwrap();
    assert!(noop.is_empty(), "{noop:?}");

    let before = engine.snapshot();
    let paused = engine
        .apply_command(Command::SetExportingPhase {
            phase: ExportingPhase::Paused,
            revision: 0,
        })
        .unwrap();
    assert_eq!(
        paused,
        vec![Event::ExportingPhaseSet {
            phase: ExportingPhase::Paused,
            revision: 0
        }]
    );
    journal.extend(paused.clone());
    assert_eq!(engine.exporting_phase(), ExportingPhase::Paused);

    // A re-proposal (lost ack) emits nothing.
    let repeat = engine
        .apply_command(Command::SetExportingPhase {
            phase: ExportingPhase::Paused,
            revision: 0,
        })
        .unwrap();
    assert!(repeat.is_empty(), "{repeat:?}");

    assert_eq!(
        Engine::replay_partition(0, journal.clone()).exporting_phase(),
        ExportingPhase::Paused,
        "full replay restores the phase"
    );
    let mut restored = Engine::from_snapshot(before);
    assert_eq!(restored.exporting_phase(), ExportingPhase::Exporting);
    restored.apply_replayed_events(paused);
    assert_eq!(restored.exporting_phase(), ExportingPhase::Paused);
    assert_eq!(
        Engine::from_snapshot(engine.snapshot()).exporting_phase(),
        ExportingPhase::Paused,
        "a snapshot carries the phase"
    );

    // Soft pause, then resume.
    for phase in [ExportingPhase::SoftPaused, ExportingPhase::Exporting] {
        let events = engine
            .apply_command(Command::SetExportingPhase { phase, revision: 0 })
            .unwrap();
        assert_eq!(
            events,
            vec![Event::ExportingPhaseSet { phase, revision: 0 }]
        );
        journal.extend(events);
        assert_eq!(engine.exporting_phase(), phase);
    }
    assert_eq!(
        Engine::replay_partition(0, journal).exporting_phase(),
        ExportingPhase::Exporting
    );
}

/// Every replica changes phase at the same log index.
#[test]
fn replicas_agree_on_the_exporting_phase() {
    let commands = [
        Command::SetExportingPhase {
            phase: ExportingPhase::SoftPaused,
            revision: 0,
        },
        Command::SetExportingPhase {
            phase: ExportingPhase::SoftPaused,
            revision: 0,
        },
        Command::SetExportingPhase {
            phase: ExportingPhase::Paused,
            revision: 0,
        },
    ];
    let outcomes: Vec<Vec<_>> = (0..2)
        .map(|_| {
            let mut replica = Engine::new();
            commands
                .iter()
                .map(|c| {
                    let out = replica.apply_command(c.clone());
                    (out, replica.exporting_phase())
                })
                .collect()
        })
        .collect();
    assert_eq!(outcomes[0], outcomes[1]);
}

/// #3427: two concurrent fan-outs (a pause at revision 1, a resume at
/// revision 2) reach the partitions in different orders. The stale pause
/// arriving after the resume is ignored, so every partition converges on the
/// newer request instead of the cluster staying `Mixed`.
#[test]
fn a_stale_revision_cannot_overwrite_a_newer_one() {
    let pause = Command::SetExportingPhase {
        phase: ExportingPhase::Paused,
        revision: 1,
    };
    let resume = Command::SetExportingPhase {
        phase: ExportingPhase::Exporting,
        revision: 2,
    };
    // Partition 0: pause, then resume. Partition 1: resume, then the stale pause.
    let mut p0 = Engine::new();
    p0.apply_command(pause.clone()).unwrap();
    p0.apply_command(resume.clone()).unwrap();
    let mut p1 = Engine::new();
    // The resume does not change the phase but still records its revision.
    assert_eq!(
        p1.apply_command(resume).unwrap(),
        vec![Event::ExportingPhaseSet {
            phase: ExportingPhase::Exporting,
            revision: 2
        }]
    );
    assert!(p1.apply_command(pause.clone()).unwrap().is_empty());
    assert_eq!(
        crate::aggregate_exporting_phases(&[p0.exporting_phase(), p1.exporting_phase()]),
        crate::AggregatedExportingPhase::Exporting
    );
    // The fence survives a snapshot.
    let mut restored = Engine::from_snapshot(p1.snapshot());
    assert!(restored.apply_command(pause).unwrap().is_empty());
}

/// #3427 review: an equal nonzero revision names exactly one request, so an
/// opposing phase reusing that stamp (a gateway restart with clock rollback)
/// is ignored and cannot flip the partition.
#[test]
fn an_equal_nonzero_revision_is_immutable() {
    let mut engine = Engine::new();
    let paused = engine
        .apply_command(Command::SetExportingPhase {
            phase: ExportingPhase::Paused,
            revision: 7,
        })
        .unwrap();
    assert_eq!(paused.len(), 1, "{paused:?}");
    let reused = engine
        .apply_command(Command::SetExportingPhase {
            phase: ExportingPhase::Exporting,
            revision: 7,
        })
        .unwrap();
    assert!(reused.is_empty(), "{reused:?}");
    assert_eq!(engine.exporting_phase(), ExportingPhase::Paused);
    assert_eq!(engine.exporting_revision(), 7);
}

/// #3429: the `exporting-control-v1` requirement is a one-way latch in
/// replicated state, so it survives a resume, a purge of the
/// `SetExportingPhase` entries (snapshot-only recovery) and a full replay.
#[test]
fn exporting_control_requirement_is_a_sticky_latch() {
    let mut engine = Engine::new();
    assert!(!engine.exporting_control_required());
    let mut journal = Vec::new();
    for phase in [ExportingPhase::Paused, ExportingPhase::Exporting] {
        journal.extend(
            engine
                .apply_command(Command::SetExportingPhase { phase, revision: 0 })
                .unwrap(),
        );
    }
    assert_eq!(engine.exporting_phase(), ExportingPhase::Exporting);
    assert!(engine.exporting_control_required(), "kept after resume");
    assert!(
        Engine::from_snapshot(engine.snapshot()).exporting_control_required(),
        "a snapshot (entries purged) carries the latch"
    );
    assert!(Engine::replay_partition(0, journal).exporting_control_required());

    // A snapshot written before the latch existed, holding a paused phase.
    let mut legacy = engine.snapshot();
    legacy.state.exporting_control_latched = false;
    legacy.state.exporting_phase = ExportingPhase::Paused;
    assert!(Engine::from_snapshot(legacy).exporting_control_required());
}

/// #3430: the `exporting-soft-pause-v1` and `exporting-revision-v1`
/// requirements survive a resume, a snapshot-only recovery and a replay.
#[test]
fn exporting_soft_pause_and_revision_requirements_are_sticky() {
    let mut engine = Engine::new();
    assert!(!engine.exporting_soft_pause_required());
    assert!(!engine.exporting_revision_required());
    let mut journal = Vec::new();
    for (phase, revision) in [
        (ExportingPhase::SoftPaused, 1),
        (ExportingPhase::Exporting, 2),
    ] {
        journal.extend(
            engine
                .apply_command(Command::SetExportingPhase { phase, revision })
                .unwrap(),
        );
    }
    assert_eq!(engine.exporting_phase(), ExportingPhase::Exporting);
    assert!(engine.exporting_soft_pause_required(), "kept after resume");
    assert!(engine.exporting_revision_required());
    let restored = Engine::from_snapshot(engine.snapshot());
    assert!(restored.exporting_soft_pause_required());
    assert!(restored.exporting_revision_required());
    let replayed = Engine::replay_partition(0, journal);
    assert!(replayed.exporting_soft_pause_required());
    assert!(replayed.exporting_revision_required());

    // A snapshot written before the latch existed, holding a soft pause.
    let mut legacy = engine.snapshot();
    legacy.state.exporting_soft_pause_latched = false;
    legacy.state.exporting_phase = ExportingPhase::SoftPaused;
    let mut legacy_engine = Engine::from_snapshot(legacy);
    assert!(legacy_engine.exporting_soft_pause_required());
    // Resuming it must keep the evidence through a later snapshot-only restart.
    legacy_engine
        .apply_command(Command::SetExportingPhase {
            phase: ExportingPhase::Exporting,
            revision: 3,
        })
        .unwrap();
    assert!(
        legacy_engine.exporting_soft_pause_required(),
        "resume keeps it"
    );
    assert!(
        Engine::from_snapshot(legacy_engine.snapshot()).exporting_soft_pause_required(),
        "a snapshot taken after resuming a legacy soft pause carries the latch"
    );
}
