//! A bound on the SQLite VM work one read may do (#4111).
//!
//! A row budget limits rows a statement *returns*; a filter no index can
//! seek still makes SQLite examine every non-matching row before it returns
//! the next match. The step budget bounds that examination: every read
//! connection carries a progress handler ([`install`]) that, while a budget
//! is armed on the current thread ([`with_step_budget`]), charges each
//! [`STEP_GRANULARITY`] VM instructions against it and interrupts the
//! running statement when it is spent.
//!
//! The budget lives in a thread-local because a connection runs one
//! statement at a time on the thread that holds it, and the read API only
//! sees `&Connection` (rusqlite's `progress_handler` needs `&mut`), so the
//! handler is installed once where each connection is opened.

use std::cell::Cell;

use rusqlite::{Connection, ErrorCode};

use super::ReadModelError;

/// VM instructions between two progress-handler calls: the resolution of
/// the budget and of [`StepBudgetOutcome::steps`].
pub const STEP_GRANULARITY: u64 = 1_000;

/// VM instructions a capped count or a page scan may spend per row of its
/// budget. A scan step over one non-matching row costs a few tens of
/// instructions, so this lets a read examine several times its row budget
/// before it is cut short.
pub const STEPS_PER_ROW: u64 = 64;

/// The fewest steps any armed budget gets, so a tiny row budget still pays
/// for the statement's fixed setup.
pub const MIN_STEPS: u64 = 64 * STEP_GRANULARITY;

#[derive(Clone, Copy)]
struct Armed {
    left: u64,
    spent: u64,
    exhausted: bool,
}

thread_local! {
    static ARMED: Cell<Option<Armed>> = const { Cell::new(None) };
}

/// The progress handler's decision: charge one granule, interrupt when spent.
fn tick() -> bool {
    ARMED.with(|a| match a.get() {
        None => false,
        Some(mut b) => {
            b.spent = b.spent.saturating_add(STEP_GRANULARITY);
            let stop = b.left <= STEP_GRANULARITY;
            b.left = b.left.saturating_sub(STEP_GRANULARITY);
            b.exhausted |= stop;
            a.set(Some(b));
            stop
        }
    })
}

/// Installs the step-budget progress handler on `conn`. Every read
/// connection the store opens must carry it, or an armed budget is not
/// enforced on that connection.
pub fn install(conn: &mut Connection) -> rusqlite::Result<()> {
    let granularity = i32::try_from(STEP_GRANULARITY).unwrap_or(i32::MAX);
    conn.progress_handler(granularity, Some(tick))
}

/// The step budget for a read bounded to `rows` rows.
pub fn steps_for_rows(rows: u64) -> u64 {
    rows.saturating_mul(STEPS_PER_ROW).max(MIN_STEPS)
}

/// What an armed region spent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepBudgetOutcome {
    /// VM instructions charged, in [`STEP_GRANULARITY`] units.
    pub steps: u64,
    /// The budget ran out and a statement was interrupted.
    pub exhausted: bool,
}

/// Runs `f` with `steps` VM instructions armed on this thread. Nested calls
/// restore the outer budget on return (the inner region's spend is not
/// charged to it).
pub fn with_step_budget<R>(steps: u64, f: impl FnOnce() -> R) -> (R, StepBudgetOutcome) {
    struct Restore(Option<Armed>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ARMED.with(|a| a.set(self.0));
        }
    }
    let outer = ARMED.with(|a| {
        a.replace(Some(Armed {
            left: steps,
            spent: 0,
            exhausted: false,
        }))
    });
    let restore = Restore(outer);
    let r = f();
    let mine = ARMED.with(|a| a.get());
    drop(restore);
    let (steps, exhausted) = mine.map_or((0, false), |b| (b.spent, b.exhausted));
    (r, StepBudgetOutcome { steps, exhausted })
}

/// Whether `e` is the interrupt a spent step budget raised.
pub fn is_interrupt(e: &ReadModelError) -> bool {
    matches!(e, ReadModelError::Sqlite(s) if s.sqlite_error_code() == Some(ErrorCode::OperationInterrupted))
}
