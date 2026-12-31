//! The instances that `GET /debug/instances` lists: a sample of the active
//! ones, or with `?keys=<key>,<key>` exactly those, so that a reader can tell
//! an instance that is gone from one the sample leaves out.

use std::fmt::Write as _;

use nano_server_storage::journal::Journal;
use nanobpmn_engine_core::{Key, ProcessInstance, ProcessInstanceState};

/// How many instances are listed when none is named.
const SAMPLE: usize = 20;

/// The keys that `?keys=` names. `None`: one of them is not a key.
pub(crate) fn named_keys(keys: Option<&str>) -> Option<Vec<Key>> {
    keys.unwrap_or_default()
        .split(',')
        .filter(|k| !k.is_empty())
        .map(|k| k.parse().ok())
        .collect()
}

/// One line per instance: those `named`, whatever their state, or else the
/// first active ones. A named instance that is not in memory is a `cold=<key>`
/// (spilled to disk) or an `absent=<key>` line.
pub(crate) fn listed(journal: &Journal, now: u64, named: &[Key]) -> String {
    let state = journal.engine().state();
    let mut out = String::new();
    if named.is_empty() {
        let active = |i: &&ProcessInstance| matches!(i.state, ProcessInstanceState::Active);
        for inst in state.instances.values().filter(active).take(SAMPLE) {
            line(&mut out, journal, now, inst);
        }
        return out;
    }
    let mut held = std::collections::BTreeSet::new();
    journal.collect_resident_instance_keys(&mut held);
    for key in named {
        match state.instances.get(key) {
            Some(inst) => line(&mut out, journal, now, inst),
            None => {
                let how = if held.contains(key) { "cold" } else { "absent" };
                let _ = writeln!(out, "    {how}={key}");
            }
        }
    }
    out
}

/// An instance with its parked element ids and the state, activation and lease
/// of each of its jobs.
fn line(out: &mut String, journal: &Journal, now: u64, inst: &ProcessInstance) {
    let s = journal.engine().state();
    let elems: Vec<String> = inst.active.values().map(|e| e.to_string()).collect();
    let jobs: Vec<String> = s
        .jobs_by_instance
        .get(&inst.key)
        .map(|js| {
            js.iter()
                .filter_map(|k| s.jobs.get(k))
                .map(|j| {
                    let due = j
                        .deadline
                        .map(|d| if d <= now { "DUE" } else { "future" })
                        .unwrap_or("none");
                    format!(
                        "{:?}(act={} dl={:?} due={} worker={:?})",
                        j.state, j.activated, j.deadline, due, j.worker
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let _ = writeln!(
        out,
        "    inst={} state={:?} elems={:?} incidents={} jobs={:?}",
        inst.key,
        inst.state,
        elems,
        inst.incidents.len(),
        jobs
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::clustered_startup_tests::deploy_and_create;

    #[test]
    fn a_named_instance_is_listed_past_the_end_of_the_sample() {
        let mut j = Journal::in_memory_partition(0);
        let keys: Vec<Key> = (0..=SAMPLE).map(|_| deploy_and_create(&mut j)).collect();
        let last = keys[SAMPLE];
        let gone = last + 1_000_000;

        let sample = listed(&j, 0, &[]);
        assert_eq!(sample.lines().count(), SAMPLE);
        assert!(!sample.contains(&format!("inst={last} ")), "{sample}");

        let named = listed(&j, 0, &[last, gone]);
        let lines: Vec<&str> = named.lines().collect();
        assert_eq!(lines.len(), 2, "{named}");
        let held = format!("    inst={last} state=Active ");
        assert!(lines[0].starts_with(&held), "{named}");
        assert!(lines[0].contains("jobs=[\"Created(act="), "{named}");
        assert_eq!(lines[1], format!("    absent={gone}"));
    }

    #[test]
    fn a_named_instance_spilled_to_disk_is_not_absent() {
        let mut j = Journal::in_memory_partition(0);
        let store = crate::varspill::VarSpillStore::open(None).expect("in-memory store");
        j.set_cold_spill(Arc::new(store), 1, 0);
        let key = deploy_and_create(&mut j);
        assert_eq!(j.force_cold_spill_all(), 1);
        assert_eq!(listed(&j, 0, &[key]), format!("    cold={key}\n"));
    }

    #[test]
    fn only_a_list_of_keys_names_instances() {
        assert_eq!(named_keys(None), Some(Vec::new()));
        assert_eq!(named_keys(Some("7,8")), Some(vec![7, 8]));
        assert_eq!(named_keys(Some("7,x")), None);
    }
}
