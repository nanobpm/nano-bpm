use super::Event;
use super::adhoc_event_kind;

#[test]
fn classifies_adhoc_lifecycle_events() {
    assert_eq!(
        adhoc_event_kind(&Event::AdHocToolActivated {
            instance_key: 1,
            container_key: 2,
            child_key: 3,
            local_variables: Default::default(),
            path_seed: Default::default(),
            path_root: None,
        }),
        Some("tool_activation")
    );
    assert_eq!(
        adhoc_event_kind(&Event::AdHocIterated {
            instance_key: 1,
            container_key: 2,
        }),
        Some("agent_iteration")
    );
    assert_eq!(
        adhoc_event_kind(&Event::AdHocCompleted {
            instance_key: 1,
            container_key: 2,
            cancelled: false,
        }),
        Some("completion")
    );
    assert_eq!(
        adhoc_event_kind(&Event::AdHocCompleted {
            instance_key: 1,
            container_key: 2,
            cancelled: true,
        }),
        Some("cancellation")
    );
}

#[test]
fn ignores_non_adhoc_events() {
    assert_eq!(
        adhoc_event_kind(&Event::AdHocToolCompleted {
            instance_key: 1,
            container_key: 2,
            child_key: 3,
            output: None,
        }),
        None,
        "tool completion is captured by ElementCompleted, not a counter"
    );
    assert_eq!(
        adhoc_event_kind(&Event::JobCompleted {
            job_key: 1,
            instance_key: 2,
            created_at: 0,
            job_type: String::new(),
            worker: None,
            completed_at: 0,
            deadline: None,
        }),
        None
    );
}
