//! The events a multi-partition apply gathers from its targets (#4789).

use std::sync::Arc;

use nanobpmn_engine_core::Event;

/// The events of several applies in order, each still shared with its apply:
/// gathering them copies and frees nothing on the async worker (#4789).
#[derive(Debug, Default)]
pub(crate) struct AppliedEvents(Vec<Arc<Vec<Event>>>);

impl From<Arc<Vec<Event>>> for AppliedEvents {
    fn from(events: Arc<Vec<Event>>) -> Self {
        Self(vec![events])
    }
}

impl AppliedEvents {
    /// Adds the events of one more apply.
    pub(crate) fn push(&mut self, events: Arc<Vec<Event>>) {
        self.0.push(events);
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Event> {
        self.0.iter().flat_map(|events| events.iter())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    /// The first value `of` finds in an apply's events.
    pub(crate) fn find<T>(&self, of: fn(&[Event]) -> Option<T>) -> Option<T> {
        self.0.iter().find_map(|events| of(events))
    }

    /// Whether `holds` for the events of any apply.
    pub(crate) fn any(&self, holds: fn(&[Event]) -> bool) -> bool {
        self.0.iter().any(|events| holds(events))
    }
}
