//! **Global user-task listeners** — replicated engine configuration that the
//! engine invokes for every user task (#3277; Zeebe 8.9 `GlobalListener`
//! records, REST `/v2/global-task-listeners`).
//!
//! A global task listener is a job type that fires on the listed user-task
//! lifecycle events of *every* user task in the cluster, in addition to the
//! model-level `zeebe:taskListener`s declared on the task. It is **engine
//! state** (`State::global_task_listeners`), changed only by the replicated
//! commands [`Command::CreateGlobalTaskListener`](crate::Command::CreateGlobalTaskListener)
//! / [`UpdateGlobalTaskListener`](crate::Command::UpdateGlobalTaskListener) /
//! [`DeleteGlobalTaskListener`](crate::Command::DeleteGlobalTaskListener),
//! which emit the additive events `GlobalTaskListenerCreated` / `Updated` /
//! `Deleted`. Like cluster variables, the host fans every mutation out to every
//! partition, so each partition's listener chain reads its own log-derived
//! copy and every replica agrees at every log position.
//!
//! **Chain order** (Zeebe parity): the globals with `after_non_global = false`
//! run first, then the model-level listeners in declaration order, then the
//! globals with `after_non_global = true`; within each global group a higher
//! `priority` runs first and ties keep id order. The order decision is the
//! pure kernel [`crate::engine::listener_order`]. A transition's chain is
//! pinned on its pending record when it starts, so a concurrent CRUD change
//! never shifts the listener indices of an in-flight chain.

use crate::model::{TaskListener, TaskListenerEventType};

/// Zeebe's default listener-job retries when a create/update omits `retries`.
pub const DEFAULT_GLOBAL_LISTENER_RETRIES: u32 = 3;

/// The user-task event a global listener subscribes to
/// (`GlobalTaskListenerEventTypeEnum`). `All` matches every event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
pub enum GlobalTaskListenerEventType {
    /// Every user-task event.
    All,
    /// [`TaskListenerEventType::Creating`].
    Creating,
    /// [`TaskListenerEventType::Assigning`].
    Assigning,
    /// [`TaskListenerEventType::Updating`].
    Updating,
    /// [`TaskListenerEventType::Completing`].
    Completing,
    /// [`TaskListenerEventType::Canceling`].
    Canceling,
}

impl GlobalTaskListenerEventType {
    /// Every wire value, in the spec's enum order.
    pub const ALL: [GlobalTaskListenerEventType; 6] = [
        Self::All,
        Self::Creating,
        Self::Assigning,
        Self::Updating,
        Self::Completing,
        Self::Canceling,
    ];

    /// The REST wire value (`all`, `creating`, …).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Creating => "creating",
            Self::Assigning => "assigning",
            Self::Updating => "updating",
            Self::Completing => "completing",
            Self::Canceling => "canceling",
        }
    }

    /// Parses a REST wire value; `None` for an unknown event type.
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|t| t.as_str() == s)
    }

    /// Whether a listener subscribed to `self` fires on `event`.
    pub fn matches(self, event: TaskListenerEventType) -> bool {
        match self {
            Self::All => true,
            Self::Creating => event == TaskListenerEventType::Creating,
            Self::Assigning => event == TaskListenerEventType::Assigning,
            Self::Updating => event == TaskListenerEventType::Updating,
            Self::Completing => event == TaskListenerEventType::Completing,
            Self::Canceling => event == TaskListenerEventType::Canceling,
        }
    }
}

/// How a global listener was defined (`GlobalListenerSourceEnum`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "SCREAMING_SNAKE_CASE"))]
pub enum GlobalListenerSource {
    /// Created through the REST API (the only source Nano supports today).
    #[default]
    Api,
    /// Declared in the broker configuration.
    Configuration,
}

impl GlobalListenerSource {
    /// The REST wire value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Api => "API",
            Self::Configuration => "CONFIGURATION",
        }
    }
}

/// One stored global user-task listener.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
pub struct GlobalTaskListener {
    /// The listener id (unique cluster-wide).
    pub id: String,
    /// The listener job type (a literal job type, never FEEL).
    pub job_type: String,
    /// The user-task events the listener fires on (deduplicated, sorted).
    pub event_types: Vec<GlobalTaskListenerEventType>,
    /// Retries of each listener job.
    pub retries: u32,
    /// Whether the listener runs after the model-level listeners.
    #[cfg_attr(feature = "serde", serde(default))]
    pub after_non_global: bool,
    /// Higher priorities run first within their group.
    #[cfg_attr(feature = "serde", serde(default))]
    pub priority: i32,
    /// How the listener was defined.
    #[cfg_attr(feature = "serde", serde(default))]
    pub source: GlobalListenerSource,
}

impl GlobalTaskListener {
    /// Whether this listener fires on `event`.
    pub fn fires_on(&self, event: TaskListenerEventType) -> bool {
        self.event_types.iter().any(|t| t.matches(event))
    }

    /// The listener as a chain entry. The job type is a literal: it is quoted
    /// as a FEEL string when it starts with `=` (after leading whitespace,
    /// matching the job resolver's expression detection) so the job resolver never
    /// evaluates it as an expression.
    pub fn to_task_listener(&self, event: TaskListenerEventType) -> TaskListener {
        let job_type = if self.job_type.trim_start().starts_with('=') {
            let escaped = self.job_type.replace('\\', "\\\\").replace('"', "\\\"");
            format!("=\"{escaped}\"")
        } else {
            self.job_type.clone()
        };
        TaskListener {
            event_type: event,
            job_type,
            retries: Some(self.retries.to_string()),
        }
    }
}

/// The replicated global task-listener registry, keyed by id. Ordered map so
/// snapshot encoding, iteration and the chain's tie-break are canonical.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct GlobalTaskListenerState {
    /// The listeners, keyed by id.
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "crate::shared_map::SharedMap::is_empty"
        )
    )]
    pub listeners: crate::shared_map::SharedMap<String, GlobalTaskListener>,
    /// One-way: set by the first create and never cleared, so the retained
    /// log/snapshot keeps requiring `global-task-listeners-v1` of every peer
    /// after the last listener is deleted (rolling-upgrade gate).
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "is_false"))]
    pub ever_used: bool,
    /// The highest distribution revision seen (#3606); see
    /// [`crate::cluster_vars::ClusterVariableState::revision`].
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "is_zero"))]
    pub revision: u64,
    /// The last applied revision per listener id, kept after a delete (the
    /// tombstone) so a stale copy cannot resurrect it (#3606).
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "crate::shared_map::SharedMap::is_empty"
        )
    )]
    pub revisions: crate::shared_map::SharedMap<String, u64>,
    /// Partition 0's pending distributions by listener id (#3606).
    #[cfg_attr(
        feature = "serde",
        serde(
            default,
            skip_serializing_if = "crate::shared_map::SharedMap::is_empty"
        )
    )]
    pub pending: crate::shared_map::SharedMap<String, u64>,
}

#[cfg(feature = "serde")]
fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[cfg(feature = "serde")]
fn is_false(b: &bool) -> bool {
    !*b
}

impl GlobalTaskListenerState {
    /// `true` when no listener is registered (snapshot `skip_serializing_if`).
    pub fn is_unused(&self) -> bool {
        self.listeners.is_empty()
            && !self.ever_used
            && self.revision == 0
            && self.revisions.is_empty()
            && self.pending.is_empty()
    }

    /// The last applied revision of listener `id` (live or tombstoned), `0`
    /// when none (#3606).
    pub fn revision_of(&self, id: &str) -> u64 {
        self.revisions.get(id).copied().unwrap_or(0)
    }

    /// Folds an applied lifecycle event's distribution bookkeeping (#3606);
    /// see [`crate::cluster_vars::ClusterVariableState::record_revision`].
    pub fn record_revision(&mut self, id: &str, revision: u64, distributed: bool) {
        if revision == 0 {
            return;
        }
        self.revision = self.revision.max(revision);
        self.revisions.insert(id.to_string(), revision);
        if !distributed {
            self.pending.insert(id.to_string(), revision);
        }
    }

    /// Clears listener `id`'s pending distribution when `revision` covers it.
    pub fn acknowledge(&mut self, id: &str, revision: u64) {
        let covered = self
            .pending
            .get(id)
            .is_some_and(|p| crate::engine::distribution_guard::ack_clears(*p, revision));
        if covered {
            self.pending.remove(id);
        }
    }

    /// The listener with `id`, if any.
    pub fn get(&self, id: &str) -> Option<&GlobalTaskListener> {
        self.listeners.get(id)
    }

    /// Every listener, in id order.
    pub fn iter(&self) -> impl Iterator<Item = &GlobalTaskListener> {
        self.listeners.values()
    }

    /// Inserts or replaces a listener (create, update and distributed upsert).
    pub fn upsert(&mut self, listener: GlobalTaskListener) {
        self.ever_used = true;
        self.listeners.insert(listener.id.clone(), listener);
    }

    /// Removes a listener. Idempotent.
    pub fn remove(&mut self, id: &str) {
        self.listeners.remove(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_types_round_trip_and_all_matches_everything() {
        for t in GlobalTaskListenerEventType::ALL {
            assert_eq!(GlobalTaskListenerEventType::parse(t.as_str()), Some(t));
        }
        assert_eq!(GlobalTaskListenerEventType::parse("bogus"), None);
        for e in [
            TaskListenerEventType::Creating,
            TaskListenerEventType::Assigning,
            TaskListenerEventType::Updating,
            TaskListenerEventType::Completing,
            TaskListenerEventType::Canceling,
        ] {
            assert!(GlobalTaskListenerEventType::All.matches(e));
        }
        assert!(!GlobalTaskListenerEventType::Creating.matches(TaskListenerEventType::Completing));
    }

    #[test]
    fn literal_job_type_is_never_evaluated_as_feel() {
        let l = GlobalTaskListener {
            id: "a".into(),
            job_type: "=x".into(),
            event_types: vec![GlobalTaskListenerEventType::All],
            retries: 2,
            after_non_global: false,
            priority: 0,
            source: GlobalListenerSource::Api,
        };
        let t = l.to_task_listener(TaskListenerEventType::Creating);
        assert_eq!(t.job_type, "=\"=x\"");
        assert_eq!(t.retries.as_deref(), Some("2"));
    }
}
