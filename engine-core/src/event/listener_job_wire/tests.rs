//! The downgrade fence on listener jobs (#4663), read by a frozen copy of the
//! previous release's record.
use serde::Deserialize;

use crate::{
    decode_event_json, event_api_json,
    model::{ListenerEventType, TaskListenerEventType},
    Event, EventDecodeError,
};

/// v0.30.1's two records.
#[allow(dead_code, reason = "decoded, never read")]
#[derive(Debug, Deserialize)]
enum Previous {
    ExecutionListenerJobCreated {
        job_key: u64,
        instance_key: u64,
        element_instance_key: u64,
        element_id: String,
        job_type: String,
        event_type: ListenerEventType,
        listener_index: usize,
        scope: u64,
        #[serde(default)]
        created_at: u64,
        retries: i32,
    },
    TaskListenerJobCreated {
        job_key: u64,
        instance_key: u64,
        element_instance_key: u64,
        element_id: String,
        user_task_key: u64,
        job_type: String,
        event_type: TaskListenerEventType,
        listener_index: usize,
        #[serde(default)]
        created_at: u64,
        retries: i32,
    },
}

fn listener_jobs(priority: i32) -> [Event; 2] {
    [
        Event::ExecutionListenerJobCreated {
            job_key: 1,
            instance_key: 2,
            element_instance_key: 3,
            element_id: "t".into(),
            job_type: "w".into(),
            event_type: ListenerEventType::End,
            listener_index: 4,
            scope: 5,
            created_at: 6,
            retries: 7,
            priority,
        },
        Event::TaskListenerJobCreated {
            job_key: 1,
            instance_key: 2,
            element_instance_key: 3,
            element_id: "t".into(),
            user_task_key: 5,
            job_type: "w".into(),
            event_type: TaskListenerEventType::Updating,
            listener_index: 4,
            created_at: 6,
            retries: 7,
            priority,
        },
    ]
}

/// What the previous release wrote for [`listener_jobs`].
const PREVIOUS_FORM: [&str; 2] = [
    r#"{"ExecutionListenerJobCreated":{"job_key":1,"instance_key":2,"element_instance_key":3,"element_id":"t","job_type":"w","event_type":"End","listener_index":4,"scope":5,"created_at":6,"retries":7}}"#,
    r#"{"TaskListenerJobCreated":{"job_key":1,"instance_key":2,"element_instance_key":3,"element_id":"t","user_task_key":5,"job_type":"w","event_type":"Updating","listener_index":4,"created_at":6,"retries":7}}"#,
];

#[test]
fn the_previous_release_refuses_a_priority_it_would_drop() {
    for priority in [0, 1, i32::MIN, i32::MAX] {
        for event in listener_jobs(priority) {
            let stored = serde_json::to_string(&event).unwrap();
            let refusal = serde_json::from_str::<Previous>(&stored)
                .unwrap_err()
                .to_string();
            assert!(
                refusal.contains("unknown variant `Prioritized`"),
                "{stored}: {refusal}"
            );
            assert_eq!(decode_event_json(&stored).unwrap(), event);
        }
    }
}

#[test]
fn the_priority_it_assumes_keeps_its_form() {
    for (event, previous) in listener_jobs(50).into_iter().zip(PREVIOUS_FORM) {
        assert_eq!(serde_json::to_string(&event).unwrap(), previous);
        serde_json::from_str::<Previous>(previous).unwrap();
        assert_eq!(decode_event_json(previous).unwrap(), event);
    }
}

/// Builds of #4663 before the fence wrote the priority plain.
#[test]
fn an_unfenced_priority_is_still_read() {
    for (event, previous) in listener_jobs(0).into_iter().zip(PREVIOUS_FORM) {
        let unfenced = previous.replace("}}", r#","priority":0}}"#);
        assert_eq!(decode_event_json(&unfenced).unwrap(), event);
    }
}

/// An unknown transition or fence is an unknown variant, never a torn record;
/// a fence without its priority is not read as 50.
#[test]
fn an_unknown_event_type_is_reported_as_one() {
    for (previous, known) in PREVIOUS_FORM.into_iter().zip([r#""End""#, r#""Updating""#]) {
        for unknown in [
            r#""Later""#,
            r#"{"Later":"End"}"#,
            r#"{"Prioritized":"Later"}"#,
        ] {
            let line = previous.replace(known, unknown);
            assert!(
                matches!(
                    decode_event_json(&line),
                    Err(EventDecodeError::UnknownVariant { ref variant, .. }) if variant == "Later"
                ),
                "{line}: {:?}",
                decode_event_json(&line)
            );
        }
        let bare = previous.replace(known, &format!(r#"{{"Prioritized":{known}}}"#));
        assert!(decode_event_json(&bare).is_err(), "{bare}");
    }
}

/// An API consumer sees one plain form, whatever the priority.
#[test]
fn the_api_form_has_no_fence() {
    for priority in [0, 50] {
        for (event, want) in listener_jobs(priority).into_iter().zip(["End", "Updating"]) {
            let json = event_api_json(&event).unwrap();
            let body = json.as_object().unwrap().values().next().unwrap();
            assert_eq!(body["event_type"], want);
            assert_eq!(body["priority"], priority);
            assert_eq!(decode_event_json(&json.to_string()).unwrap(), event);
        }
    }
}
