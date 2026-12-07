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

/// #2420: over every input, a fragment batch is accepted only as a
/// marker-published `Begin`/`Continue` carrying no whole record that (when
/// `Last`) reassembles; with a record half-staged, nothing but a `Begin`
/// (which discards it) or the next fragment is accepted, so staged records
/// are never published while a record is incomplete. Otherwise the step is
/// exactly `install_step`.
#[kani::proof]
fn install_stage_fragment_step_never_publishes_partial() {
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
    let shape = match kani::any::<u8>() % 3 {
        0 => FragmentShape::None,
        1 => FragmentShape::Partial,
        _ => FragmentShape::Last,
    };
    let has_staged: bool = kani::any();
    let staged_unit: u64 = kani::any();
    let staged_seq: u64 = kani::any();
    let staged_marked: bool = kani::any();
    let input = FragmentInput {
        shape,
        carries_records: kani::any(),
        pending: kani::any(),
        valid: kani::any(),
    };
    let step = install_step_fragmented(
        stage,
        has_staged,
        staged_unit,
        staged_seq,
        staged_marked,
        input,
    );
    let base = install_step(stage, has_staged, staged_unit, staged_seq, staged_marked);
    let is_begin = matches!(
        stage,
        InstallStage::Begin { .. } | InstallStage::MarkedBegin { .. }
    );
    // Never publish staged records over a half-staged record.
    if has_staged && input.pending {
        assert!(!step.publish_staged);
        assert!(!step.stage_carried || is_begin || shape != FragmentShape::None);
    }
    // A fragment is accepted only in its shape.
    if shape != FragmentShape::None && step != NOTHING {
        assert!(matches!(
            stage,
            InstallStage::MarkedBegin { .. } | InstallStage::MarkedContinue { .. }
        ));
        assert!(!input.carries_records && input.valid);
        assert!(!step.publish_carried && !step.publish_staged);
    }
    // The refinement never adds an action to `install_step`.
    assert!(!step.publish_staged || base.publish_staged);
    assert!(!step.stage_carried || base.stage_carried);
    assert!(!step.discard_staged || base.discard_staged);
    assert!(!step.publish_carried || base.publish_carried);
    kani::cover!(shape == FragmentShape::Last && step.stage_carried);
    kani::cover!(shape == FragmentShape::Partial && step.discard_staged);
    kani::cover!(input.pending && has_staged && base.publish_staged);
}
