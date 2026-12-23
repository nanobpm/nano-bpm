//! Pure decision for a positioned export batch (#3611): which prefix of a
//! batch the projection cursor already covers, and where the rest goes.
//!
//! A batch whose first event sits at absolute, 1-based journal position
//! `base + 1` may overlap events the store already projected (a restart or a
//! reseed re-ships a prefix). Re-projecting those at the cursor would give
//! each a position that is not its own, and would advance the cursor past
//! journal events that were never delivered. The kernel keeps the overlap
//! out: events at or below the cursor are skipped, the rest keep their
//! journal positions.

/// How to project one batch of `len` events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ExportWindow {
    /// Leading events already at or below the cursor: not projected again.
    pub skip: usize,
    /// The position before the first projected event (the cursor the batch
    /// continues from). Projected event `j` (after the skip) sits at
    /// `from + j + 1`.
    pub from: u64,
    /// Whether `base` lay beyond the cursor (events between them were never
    /// delivered). The batch is then appended at the cursor, as an unpositioned
    /// batch is, so nothing is dropped; the caller logs it.
    pub gap: bool,
}

/// Decides the window for a batch of `len` events whose first event is at
/// `base + 1` (`None`: an unpositioned batch, appended at the cursor).
/// Total: no panics, saturating arithmetic.
pub(crate) fn export_window(cursor: u64, base: Option<u64>, len: usize) -> ExportWindow {
    let Some(base) = base else {
        return ExportWindow {
            skip: 0,
            from: cursor,
            gap: false,
        };
    };
    if base > cursor {
        return ExportWindow {
            skip: 0,
            from: cursor,
            gap: true,
        };
    }
    let covered = cursor - base;
    let skip = if covered >= len as u64 {
        len
    } else {
        covered as usize
    };
    ExportWindow {
        skip,
        from: cursor,
        gap: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unpositioned_batch_appends_at_the_cursor() {
        assert_eq!(
            export_window(7, None, 3),
            ExportWindow {
                skip: 0,
                from: 7,
                gap: false
            }
        );
    }

    #[test]
    fn contiguous_batch_projects_everything() {
        assert_eq!(
            export_window(7, Some(7), 3),
            ExportWindow {
                skip: 0,
                from: 7,
                gap: false
            }
        );
    }

    #[test]
    fn overlap_below_the_cursor_is_skipped_entirely() {
        assert_eq!(export_window(10, Some(2), 3).skip, 3);
        assert_eq!(export_window(10, Some(7), 3).skip, 3);
    }

    #[test]
    fn overlap_spanning_the_cursor_projects_only_the_new_suffix() {
        // Events at 6, 7, 8, 9; cursor 7: 6 and 7 are skipped, 8 and 9 land
        // at their own positions.
        assert_eq!(
            export_window(7, Some(5), 4),
            ExportWindow {
                skip: 2,
                from: 7,
                gap: false
            }
        );
    }

    #[test]
    fn gap_beyond_the_cursor_appends_and_flags() {
        assert_eq!(
            export_window(7, Some(9), 2),
            ExportWindow {
                skip: 0,
                from: 7,
                gap: true
            }
        );
    }

    /// Exhaustive up to a bound: every projected event lands at its own
    /// journal position, and nothing at or below the cursor is projected.
    #[test]
    fn exhaustive_positions_match_the_journal() {
        for cursor in 0u64..12 {
            for base in 0u64..12 {
                for len in 0usize..8 {
                    let w = export_window(cursor, Some(base), len);
                    assert!(w.skip <= len);
                    if w.gap {
                        assert!(base > cursor);
                        continue;
                    }
                    for j in w.skip..len {
                        let journal = base + j as u64 + 1;
                        let assigned = w.from + (j - w.skip) as u64 + 1;
                        assert_eq!(journal, assigned);
                        assert!(journal > cursor);
                    }
                    for j in 0..w.skip {
                        assert!(base + (j as u64) < cursor);
                    }
                }
            }
        }
    }
}
