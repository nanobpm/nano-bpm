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

/// Appends the indices `i < n` with `after[i] == group` to `out`, stably
/// ordered by `priorities[i]` descending (insertion sort; total).
fn push_group(priorities: &[i32], after: &[bool], n: usize, group: bool, out: &mut Vec<Slot>) {
    let start = out.len();
    let mut i = 0;
    while i < n {
        let (Some(&p), Some(&a)) = (priorities.get(i), after.get(i)) else {
            return;
        };
        if a == group {
            out.push(Slot::Global(i));
            // Bubble the new slot left past every strictly lower priority.
            let mut j = out.len().saturating_sub(1);
            while j > start {
                let prev = match out.get(j.saturating_sub(1)) {
                    Some(Slot::Global(k)) => priorities.get(*k).copied(),
                    _ => None,
                };
                match prev {
                    Some(q) if q < p => {
                        out.swap(j.saturating_sub(1), j);
                        j = j.saturating_sub(1);
                    }
                    _ => break,
                }
            }
        }
        i = i.saturating_add(1);
    }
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
    let mut out = Vec::with_capacity(n.saturating_add(model_len));
    push_group(priorities, after, n, false, &mut out);
    let mut m = 0;
    while m < model_len {
        out.push(Slot::Model(m));
        m = m.saturating_add(1);
    }
    push_group(priorities, after, n, true, &mut out);
    out
}

#[cfg(test)]
mod tests;

#[cfg(kani)]
mod kani_proofs;
