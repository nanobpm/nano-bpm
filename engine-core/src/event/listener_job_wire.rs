//! The persisted form of [`Event::ExecutionListenerJobCreated`] and
//! [`Event::TaskListenerJobCreated`](crate::Event::TaskListenerJobCreated) (#4663).
//!
//! A release before #4663 gives every listener job priority 50 and ignores an
//! unknown field, so a plain `priority: 0` would let a downgraded binary replay
//! the job into another place in the activation order. Any other priority than
//! 50 therefore wraps `event_type`, an enum every release decodes and none
//! extends, in `Prioritized`: that binary refuses the record with an
//! unknown-variant error. A job with priority 50 (all of them until every
//! cluster member supports #4663) keeps the previous form byte for byte.
//!
//! [`Event::ExecutionListenerJobCreated`]: crate::Event::ExecutionListenerJobCreated

use std::marker::PhantomData;

use serde::{
    de::{DeserializeOwned, Error, IntoDeserializer, MapAccess, Visitor},
    Deserialize, Deserializer, Serialize, Serializer,
};

use crate::{
    model::ElementId,
    state::types::{default_job_priority, default_job_retries, Key},
};

const FENCE: &str = "Prioritized";

/// A listener's transition, written inside the fence when `fenced`.
struct EventType<T> {
    inner: T,
    fenced: bool,
}

impl<T: Serialize> Serialize for EventType<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.fenced {
            serializer.serialize_newtype_variant("EventType", 0, FENCE, &self.inner)
        } else {
            self.inner.serialize(serializer)
        }
    }
}

/// Not `untagged`: that would hide the unknown-variant error of a transition
/// this build does not know, which replay must report as one.
impl<'de, T: DeserializeOwned> Deserialize<'de> for EventType<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EventTypeVisitor<T>(PhantomData<T>);

        impl<'de, T: DeserializeOwned> Visitor<'de> for EventTypeVisitor<T> {
            type Value = EventType<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a listener event type")
            }

            fn visit_str<E: Error>(self, name: &str) -> Result<Self::Value, E> {
                Ok(EventType {
                    inner: T::deserialize(name.into_deserializer())?,
                    fenced: false,
                })
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                match map.next_key::<String>()? {
                    Some(tag) if tag == FENCE => Ok(EventType {
                        inner: map.next_value()?,
                        fenced: true,
                    }),
                    Some(tag) => Err(A::Error::unknown_variant(&tag, &[FENCE])),
                    None => Err(A::Error::custom("empty listener event type")),
                }
            }
        }

        deserializer.deserialize_any(EventTypeVisitor(PhantomData))
    }
}

/// Both records: `scope` is the execution listener's, `user_task_key` the task
/// listener's.
#[derive(Serialize, Deserialize)]
#[serde(bound(serialize = "T: Serialize", deserialize = "T: DeserializeOwned"))]
struct Wire<T> {
    job_key: Key,
    instance_key: Key,
    element_instance_key: Key,
    element_id: ElementId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    user_task_key: Option<Key>,
    job_type: String,
    event_type: EventType<T>,
    listener_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scope: Option<Key>,
    #[serde(default)]
    created_at: u64,
    #[serde(default = "default_job_retries")]
    retries: i32,
    /// Absent exactly when the record is not fenced; this branch once wrote
    /// it plain, which is still read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    priority: Option<i32>,
}

/// The priority to write, `None` for the one a previous release assumes.
fn stored_priority(priority: i32) -> Option<i32> {
    (priority != default_job_priority()).then_some(priority)
}

impl<T> Wire<T> {
    fn priority<E: Error>(&self) -> Result<i32, E> {
        match self.priority {
            Some(priority) => Ok(priority),
            None if self.event_type.fenced => Err(E::missing_field("priority")),
            None => Ok(default_job_priority()),
        }
    }
}

// serde passes and expects a variant's fields in declaration order: a field
// added to a variant does not compile until it is added here.

pub(crate) mod execution {
    use super::*;
    use crate::model::ListenerEventType;

    type Fields = (
        Key,
        Key,
        Key,
        ElementId,
        String,
        ListenerEventType,
        usize,
        Key,
        u64,
        i32,
        i32,
    );

    #[allow(
        clippy::too_many_arguments,
        clippy::trivially_copy_pass_by_ref,
        reason = "the signature serde calls: a reference to each field"
    )]
    pub(crate) fn serialize<S: Serializer>(
        job_key: &Key,
        instance_key: &Key,
        element_instance_key: &Key,
        element_id: &ElementId,
        job_type: &str,
        event_type: &ListenerEventType,
        listener_index: &usize,
        scope: &Key,
        created_at: &u64,
        retries: &i32,
        priority: &i32,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let priority = stored_priority(*priority);
        Wire {
            job_key: *job_key,
            instance_key: *instance_key,
            element_instance_key: *element_instance_key,
            element_id: element_id.clone(),
            user_task_key: None,
            job_type: job_type.to_string(),
            event_type: EventType {
                inner: *event_type,
                fenced: priority.is_some(),
            },
            listener_index: *listener_index,
            scope: Some(*scope),
            created_at: *created_at,
            retries: *retries,
            priority,
        }
        .serialize(serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Fields, D::Error> {
        let wire = Wire::deserialize(d)?;
        let priority = wire.priority()?;
        Ok((
            wire.job_key,
            wire.instance_key,
            wire.element_instance_key,
            wire.element_id,
            wire.job_type,
            wire.event_type.inner,
            wire.listener_index,
            wire.scope.ok_or_else(|| D::Error::missing_field("scope"))?,
            wire.created_at,
            wire.retries,
            priority,
        ))
    }
}

pub(crate) mod task {
    use super::*;
    use crate::model::TaskListenerEventType;

    type Fields = (
        Key,
        Key,
        Key,
        ElementId,
        Key,
        String,
        TaskListenerEventType,
        usize,
        u64,
        i32,
        i32,
    );

    #[allow(
        clippy::too_many_arguments,
        clippy::trivially_copy_pass_by_ref,
        reason = "the signature serde calls: a reference to each field"
    )]
    pub(crate) fn serialize<S: Serializer>(
        job_key: &Key,
        instance_key: &Key,
        element_instance_key: &Key,
        element_id: &ElementId,
        user_task_key: &Key,
        job_type: &str,
        event_type: &TaskListenerEventType,
        listener_index: &usize,
        created_at: &u64,
        retries: &i32,
        priority: &i32,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let priority = stored_priority(*priority);
        Wire {
            job_key: *job_key,
            instance_key: *instance_key,
            element_instance_key: *element_instance_key,
            element_id: element_id.clone(),
            user_task_key: Some(*user_task_key),
            job_type: job_type.to_string(),
            event_type: EventType {
                inner: *event_type,
                fenced: priority.is_some(),
            },
            listener_index: *listener_index,
            scope: None,
            created_at: *created_at,
            retries: *retries,
            priority,
        }
        .serialize(serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Fields, D::Error> {
        let wire = Wire::deserialize(d)?;
        let priority = wire.priority()?;
        Ok((
            wire.job_key,
            wire.instance_key,
            wire.element_instance_key,
            wire.element_id,
            wire.user_task_key
                .ok_or_else(|| D::Error::missing_field("user_task_key"))?,
            wire.job_type,
            wire.event_type.inner,
            wire.listener_index,
            wire.created_at,
            wire.retries,
            priority,
        ))
    }
}

#[cfg(test)]
mod tests;
