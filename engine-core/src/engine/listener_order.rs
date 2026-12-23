//! The task-listener chain order as a pure kernel (#3277).
//!
//! A user task's listener chain for one event merges the **global** task
//! listeners (replicated configuration, `State::global_task_listeners`) with
//! the **model-level** `zeebe:taskListener`s declared on the task. Zeebe
//! order: the globals with `afterNonGlobal = false` first, then the model
//! listeners in declaration order, then the globals with
//! `afterNonGlobal = true`; within each global group a higher `priority`
//! runs first and equal priorities keep their input (id) order.
//!
//! This module is the *decision* half; `Engine::task_listeners_of` is the
//! collector that filters the globals by event type and maps the slots back
//! to listeners. Keep it dependency-free and in the subset Aeneas extracts
//! (see AGENTS.md, "Write Provable Code").

/// One position of the merged chain.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Slot {
    /// The global listener at this index of the collector's input slices.
    Global(usize),
    /// The model-level listener at this declaration index.
    Model(usize),
}

/// The priority of a global slot (`i32::MIN` for anything else, which the
/// group ranges never contain).
fn prio_of(priorities: &[i32], slot: Slot) -> i32 {
    match slot {
        Slot::Global(k) => match priorities.get(k) {
            Some(&p) => p,
            None => i32::MIN,
        },
        Slot::Model(_) => i32::MIN,
    }
}

/// Stable bottom-up merge sort of `out[start..end]` by priority descending,
/// using `scratch` (at least `end - start` long). O(m log m) for `m` slots:
/// the registry is unbounded, so a quadratic sort would stall the engine
/// actor (#3363 review). Total: does nothing on out-of-range bounds.
fn sort_group(
    priorities: &[i32],
    out: &mut [Slot],
    scratch: &mut [Slot],
    start: usize,
    end: usize,
) {
    if end > out.len() || start > end {
        return;
    }
    let m = end - start;
    if scratch.len() < m {
        return;
    }
    let mut width: usize = 1;
    while width < m {
        // One pass: merge every adjacent run pair into `scratch`.
        let mut lo: usize = 0;
        while lo < m {
            let mid = if m - lo > width { lo + width } else { m };
            let hi = if m - mid > width { mid + width } else { m };
            let (mut i, mut j, mut k) = (lo, mid, lo);
            while k < hi {
                let take_left = if i < mid && j < hi {
                    let (Some(&l), Some(&r)) = (out.get(start + i), out.get(start + j)) else {
                        return;
                    };
                    // Ties keep the left (earlier, lower-id) slot: stable.
                    prio_of(priorities, l) >= prio_of(priorities, r)
                } else {
                    i < mid
                };
                let src = if take_left { start + i } else { start + j };
                let (Some(&v), Some(cell)) = (out.get(src), scratch.get_mut(k)) else {
                    return;
                };
                *cell = v;
                if take_left {
                    i += 1;
                } else {
                    j += 1;
                }
                k += 1;
            }
            lo = hi;
        }
        let mut c: usize = 0;
        while c < m {
            let (Some(&v), Some(cell)) = (scratch.get(c), out.get_mut(start + c)) else {
                return;
            };
            *cell = v;
            c += 1;
        }
        width = width.saturating_mul(2);
    }
}

/// Writes the indices `i < n` with `after[i] == group` into `out` from
/// `*len`, stably ordered by `priorities[i]` descending. Total: stops when
/// `out` is full.
fn push_group(
    priorities: &[i32],
    after: &[bool],
    n: usize,
    group: bool,
    out: &mut [Slot],
    scratch: &mut [Slot],
    len: &mut usize,
) {
    let start = *len;
    let mut i = 0;
    while i < n {
        let Some(&a) = after.get(i) else {
            break;
        };
        if a == group {
            let Some(cell) = out.get_mut(*len) else {
                break;
            };
            *cell = Slot::Global(i);
            *len = len.saturating_add(1);
        }
        i = i.saturating_add(1);
    }
    sort_group(priorities, out, scratch, start, *len);
}

/// The merged chain order written into `out`; returns the number of slots
/// written. Allocation-free core of [`order_chain`] (the Kani harness checks
/// it over fixed arrays). `scratch` is the merge buffer; it must hold every
/// global (`min(priorities.len(), after.len())` slots), else nothing is
/// written and 0 is returned. Total: stops when `out` is full.
pub fn fill_chain(
    model_len: usize,
    priorities: &[i32],
    after: &[bool],
    out: &mut [Slot],
    scratch: &mut [Slot],
) -> usize {
    let n = if priorities.len() < after.len() {
        priorities.len()
    } else {
        after.len()
    };
    if scratch.len() < n {
        return 0;
    }
    let mut len = 0;
    push_group(priorities, after, n, false, out, scratch, &mut len);
    let mut m = 0;
    while m < model_len {
        let Some(cell) = out.get_mut(len) else {
            break;
        };
        *cell = Slot::Model(m);
        len = len.saturating_add(1);
        m = m.saturating_add(1);
    }
    push_group(priorities, after, n, true, out, scratch, &mut len);
    len
}

/// The merged chain order for `model_len` model listeners and the globals
/// described by `priorities` / `after` (parallel slices; a length mismatch
/// considers only the common prefix). Total: no panic, no overflow.
pub fn order_chain(model_len: usize, priorities: &[i32], after: &[bool]) -> Vec<Slot> {
    let n = if priorities.len() < after.len() {
        priorities.len()
    } else {
        after.len()
    };
    let mut out = vec![Slot::Model(0); n.saturating_add(model_len)];
    let mut scratch = vec![Slot::Model(0); n];
    let len = fill_chain(model_len, priorities, after, &mut out, &mut scratch);
    out.truncate(len);
    out
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
