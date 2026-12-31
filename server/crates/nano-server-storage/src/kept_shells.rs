//! Ended instances whose shell a member keeps although the exporter projected
//! them (<https://github.com/nanobpm/nano-bpm/issues/4957>).
//!
//! A promoted member's read model is in memory, and a restart rebuilds it from
//! the engine. The engine keeps the ended element instances for that
//! ([`EndedElements`]), but an element row needs its process instance's row, so
//! a shell stays until the last ended element that can need it is gone. That
//! bounds the shells by the same cap. That includes the shells the read model was
//! backfilled from and those of an adopted snapshot or a rebuilt engine: some are
//! from before a restart, and would add up over restarts otherwise.

use std::collections::VecDeque;

use nanobpmn_engine_core::{ENDED_ELEMENTS_CAP, EndedElements, Key};

/// The kept shells, oldest first.
#[derive(Debug, Default)]
pub(crate) struct KeptShells {
    /// Each with the position its instance's ended elements are all below.
    shells: VecDeque<(u64, Key)>,
}

impl KeptShells {
    /// The shells of `ended`, which the engine already held. An engine without
    /// any ended element says nothing about how long they are needed (an older
    /// release wrote its snapshot): they are not listed, and stay while the
    /// member projects.
    pub(crate) fn carried_over(
        ended: impl IntoIterator<Item = Key>,
        elements: &EndedElements,
    ) -> Self {
        let mut kept = Self::default();
        if !elements.is_empty() {
            kept.keep(ended, elements);
        }
        kept
    }

    /// Keeps the shells of `ended`: instances that already ended, so no later
    /// element is theirs.
    pub(crate) fn keep(&mut self, ended: impl IntoIterator<Item = Key>, elements: &EndedElements) {
        let end = elements.end_position();
        self.shells.extend(ended.into_iter().map(|key| (end, key)));
    }

    /// Removes and returns the shells no ended element needs any more, and the
    /// oldest ones past the cap.
    pub(crate) fn release(&mut self, elements: &EndedElements) -> Vec<Key> {
        let start = elements.start_position();
        let mut released = Vec::new();
        while let Some(&(end, key)) = self.shells.front()
            && (end <= start || self.shells.len() > ENDED_ELEMENTS_CAP)
        {
            self.shells.pop_front();
            released.push(key);
        }
        released
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Instances without an element cannot pile up behind one that has some.
    #[test]
    fn the_shells_are_bounded() {
        use nanobpmn_engine_core::{Command, ProcessBuilder};
        let demo = ProcessBuilder::new("demo")
            .start_event("start")
            .end_event("end")
            .connect("start", "end")
            .build()
            .expect("valid");
        let mut journal = crate::journal::Journal::in_memory();
        for (index, command) in [
            (1, Command::DeployProcess(demo)),
            (2, Command::create_instance("demo")),
        ] {
            journal.begin_raft_entry();
            let _ = journal.apply_command_at(command, 1).expect("applies");
            let _ = journal
                .commit_raft_entry(index, String::new())
                .expect("the entry commits");
        }
        let elements = &journal.engine().state().ended_elements;
        assert!(!elements.is_empty());
        let mut kept = KeptShells::default();
        kept.keep([1], elements);
        assert!(kept.release(elements).is_empty());
        let cap = ENDED_ELEMENTS_CAP as Key;
        kept.keep(1_000_000..1_000_000 + cap + 1, elements);
        assert_eq!(kept.release(elements).len(), 2);
        assert_eq!(kept.shells.len(), ENDED_ELEMENTS_CAP);
    }
}
