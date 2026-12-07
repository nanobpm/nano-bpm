use super::*;

fn stages(unit: u64, seq: u64) -> [InstallStage; 7] {
    [
        InstallStage::Publish,
        InstallStage::Begin { unit },
        InstallStage::Continue { unit, seq },
        InstallStage::Commit { unit, seq },
        InstallStage::MarkedBegin { unit },
        InstallStage::MarkedContinue { unit, seq },
        InstallStage::MarkedCommit { unit, seq },
    ]
}

/// Exhaustive over every input (two units, three positions): only the
/// staged unit's NEXT `Commit` publishes staged records, only a `Begin` of
/// another unit discards, a `Begin` of the staged unit does nothing, any
/// other `Continue`/`Commit` does nothing, and only `Publish`/a next
/// `Commit` publish the carried records.
#[test]
fn install_step_is_exact_over_every_input() {
    for unit in [1u64, 2] {
        for seq in [0u64, 1, 2] {
            for stage in stages(unit, seq) {
                for has_staged in [false, true] {
                    for staged_unit in [0u64, 1, 2] {
                        for staged_seq in [0u64, 1, u64::MAX] {
                            for staged_marked in [false, true] {
                                let step = install_step(
                                    stage,
                                    has_staged,
                                    staged_unit,
                                    staged_seq,
                                    staged_marked,
                                );
                                let same = has_staged && staged_unit == unit;
                                let next = same
                                    && stage.is_marked() == staged_marked
                                    && staged_seq.checked_add(1) == Some(seq);
                                let begin = matches!(
                                    stage,
                                    InstallStage::Begin { .. } | InstallStage::MarkedBegin { .. }
                                );
                                let cont = matches!(
                                    stage,
                                    InstallStage::Continue { .. }
                                        | InstallStage::MarkedContinue { .. }
                                );
                                let commit = matches!(
                                    stage,
                                    InstallStage::Commit { .. } | InstallStage::MarkedCommit { .. }
                                );
                                assert_eq!(step.stage_carried, (begin && !same) || (cont && next));
                                assert_eq!(step.publish_staged, commit && next);
                                assert_eq!(
                                    step.publish_carried,
                                    stage == InstallStage::Publish || (commit && next)
                                );
                                assert_eq!(step.discard_staged, begin && has_staged && !same);
                                assert!(!(step.publish_staged && step.discard_staged));
                                assert!(!(step.stage_carried && step.publish_carried));
                            }
                        }
                    }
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
    assert!(
        !install_step(
            InstallStage::Continue { unit: a, seq: 1 },
            true,
            b,
            0,
            false
        )
        .stage_carried
    );
    let commit_a = install_step(InstallStage::Commit { unit: a, seq: 1 }, true, b, 0, false);
    assert!(!commit_a.publish_staged && !commit_a.publish_carried);
    assert!(
        install_step(InstallStage::Commit { unit: b, seq: 1 }, true, b, 0, false).publish_staged
    );
}

/// A timed-out `Begin` committing after its retry and a `Continue`
/// (Begin, Continue, delayed Begin, Commit): the delayed `Begin` must not
/// discard the staged prefix, so the `Commit` publishes the whole unit.
#[test]
fn a_delayed_duplicate_begin_of_the_staged_unit_does_nothing() {
    let step = install_step(InstallStage::Begin { unit: 1 }, true, 1, 1, false);
    assert_eq!(step, NOTHING);
    assert!(
        install_step(InstallStage::Commit { unit: 1, seq: 2 }, true, 1, 1, false).publish_staged
    );
}

/// A duplicate, skipped or reordered `Continue`/`Commit` of the staged unit
/// stages and publishes nothing.
#[test]
fn only_the_next_position_of_the_staged_unit_is_accepted() {
    // Duplicate Continue (position 1 already staged).
    assert_eq!(
        install_step(
            InstallStage::Continue { unit: 1, seq: 1 },
            true,
            1,
            1,
            false
        ),
        NOTHING
    );
    // Skipped Continue (position 2 missing) and Commit.
    assert_eq!(
        install_step(
            InstallStage::Continue { unit: 1, seq: 3 },
            true,
            1,
            1,
            false
        ),
        NOTHING
    );
    assert_eq!(
        install_step(InstallStage::Commit { unit: 1, seq: 3 }, true, 1, 1, false),
        NOTHING
    );
    // Saturated position never wraps.
    assert_eq!(
        install_step(
            InstallStage::Commit { unit: 1, seq: 0 },
            true,
            1,
            u64::MAX,
            false
        ),
        NOTHING
    );
}

#[test]
fn publish_is_the_default_stage() {
    assert_eq!(InstallStage::default(), InstallStage::Publish);
    assert!(InstallStage::Publish.is_publish());
    assert!(!InstallStage::Commit { unit: 1, seq: 1 }.is_publish());
    assert_eq!(InstallStage::Continue { unit: 7, seq: 3 }.unit(), 7);
    assert_eq!(InstallStage::Continue { unit: 7, seq: 3 }.seq(), 3);
    assert_eq!(InstallStage::Begin { unit: 7 }.seq(), 0);
    assert_eq!(InstallStage::Publish.unit(), 0);
}

/// The staged-unit bound (#2387): exactly up to the bound fits, one byte
/// over does not, and an overflowing sum fails closed.
#[test]
fn staged_total_fits_is_exact_at_the_bound() {
    const _: () = assert!(MAX_STAGED_INSTALL_BYTES < MAX_ATOMIC_FRAME_BYTES);
    assert!(staged_total_fits(0, 0));
    assert!(staged_total_fits(MAX_STAGED_INSTALL_BYTES - 10, 10));
    assert!(!staged_total_fits(MAX_STAGED_INSTALL_BYTES - 10, 11));
    assert!(!staged_total_fits(MAX_STAGED_INSTALL_BYTES + 1, 0));
    assert!(!staged_total_fits(u64::MAX, 1));
}

/// #2423: a batch of the other publication mode is never the staged unit's
/// next batch, so a marked `Commit` cannot publish a legacy-staged unit (or
/// vice versa) and the two modes never mix inside one unit.
#[test]
fn publication_modes_never_mix_within_a_unit() {
    let marked = install_step(
        InstallStage::MarkedCommit { unit: 1, seq: 1 },
        true,
        1,
        0,
        false,
    );
    assert_eq!(marked, NOTHING);
    let legacy = install_step(InstallStage::Commit { unit: 1, seq: 1 }, true, 1, 0, true);
    assert_eq!(legacy, NOTHING);
    let cont = install_step(
        InstallStage::MarkedContinue { unit: 1, seq: 1 },
        true,
        1,
        0,
        true,
    );
    assert!(cont.stage_carried);
    assert!(
        install_step(
            InstallStage::MarkedCommit { unit: 1, seq: 2 },
            true,
            1,
            1,
            true
        )
        .publish_staged
    );
}

/// #2423: `with_marker` is the single mapping between the two families: it
/// round-trips unit and position, and only `Publish` is mode-free.
#[test]
fn with_marker_round_trips_every_stage() {
    for stage in stages(7, 3) {
        for marked in [false, true] {
            let mapped = stage.with_marker(marked);
            assert_eq!(mapped.unit(), stage.unit());
            assert_eq!(mapped.seq(), stage.seq());
            assert_eq!(mapped.is_marked(), marked && !stage.is_publish());
            assert_eq!(mapped.with_marker(stage.is_marked()), stage);
        }
    }
}

/// #2423: the staged-unit byte bound applies only to legacy staged batches.
#[test]
fn staged_bound_applies_only_to_legacy_units() {
    for stage in stages(1, 1) {
        assert_eq!(
            staged_bound_applies(stage),
            !stage.is_publish() && !stage.is_marked()
        );
    }
}

/// #2420: exhaustive over every input. A record fragment is accepted only
/// on a marker-published `Begin`/`Continue` that carries no whole record and
/// (when it completes the record) reassembles validly; with a fragment
/// pending, only the unit's next fragment is accepted (a whole-record
/// `Continue` or a `Commit` would publish a partial unit, so it does
/// nothing); otherwise the step is exactly [`install_step`].
#[test]
fn install_step_fragmented_is_exact_over_every_input() {
    let shapes = [
        FragmentShape::None,
        FragmentShape::Partial,
        FragmentShape::Last,
    ];
    for unit in [1u64, 2] {
        for seq in [0u64, 1, 2] {
            for stage in stages(unit, seq) {
                for has_staged in [false, true] {
                    for staged_unit in [0u64, 1] {
                        for staged_seq in [0u64, 1] {
                            for staged_marked in [false, true] {
                                for fragment in shapes {
                                    for carries_records in [false, true] {
                                        for pending in [false, true] {
                                            for valid in [false, true] {
                                                let got = install_step_fragmented(
                                                    stage,
                                                    has_staged,
                                                    staged_unit,
                                                    staged_seq,
                                                    staged_marked,
                                                    FragmentInput {
                                                        shape: fragment,
                                                        carries_records,
                                                        pending,
                                                        valid,
                                                    },
                                                );
                                                let base = install_step(
                                                    stage,
                                                    has_staged,
                                                    staged_unit,
                                                    staged_seq,
                                                    staged_marked,
                                                );
                                                let fragment_ok = matches!(
                                                    stage,
                                                    InstallStage::MarkedBegin { .. }
                                                        | InstallStage::MarkedContinue { .. }
                                                ) && !carries_records
                                                    && valid;
                                                let resumes_pending = has_staged
                                                    && pending
                                                    && !matches!(
                                                        stage,
                                                        InstallStage::Publish
                                                            | InstallStage::Begin { .. }
                                                            | InstallStage::MarkedBegin { .. }
                                                    );
                                                let want = if fragment != FragmentShape::None {
                                                    if fragment_ok {
                                                        base
                                                    } else {
                                                        NOTHING
                                                    }
                                                } else if resumes_pending {
                                                    NOTHING
                                                } else {
                                                    base
                                                };
                                                assert_eq!(got, want);
                                                // Never publish while a record is half-staged.
                                                if pending && has_staged && !got.discard_staged {
                                                    assert!(!got.publish_staged);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
