//! Disk-pressure start admission for engine-internal starts (#2277): under
//! the envelope's shed stamp ([`Engine::set_start_admission_shed`]) a message
//! start is dropped, a timer start stays armed, and a routed start dispatch is
//! refused retryably — while the same commands still advance existing
//! instances.
use super::*;

/// "p": message start "go" -> end. "c": catch "go" (keyed on `k`) -> end.
fn deployed() -> Engine {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            ProcessBuilder::new("p")
                .message_start_event("ms", "go")
                .end_event("end")
                .connect("ms", "end")
                .build()
                .unwrap(),
        ))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(
            ProcessBuilder::new("c")
                .start_event("s")
                .message_intermediate_catch_event("catch", "go", "k")
                .end_event("e")
                .connect("s", "catch")
                .connect("catch", "e")
                .build()
                .unwrap(),
        ))
        .unwrap();
    engine
}

fn created(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
        .count()
}

#[test]
fn shed_publish_correlates_existing_instances_but_starts_none() {
    let mut engine = deployed();
    let waiting = engine
        .apply_command(Command::create_instance_with(
            "c",
            vars(&[("k", Value::Str("a".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    engine.set_start_admission_shed(true);
    // Correlates the waiting catch, which completes its instance...
    let fired = engine.correlate_message("go", "a", BTreeMap::new(), 0);
    assert!(engine.is_completed(waiting), "{fired:?}");
    // ...and a publish with no waiting subscription starts nothing.
    let fired = engine.correlate_message("go", "b", BTreeMap::new(), 0);
    assert_eq!(created(&fired), 0, "{fired:?}");
    assert!(!fired
        .iter()
        .any(|e| matches!(e, Event::MessageStartEventCorrelated { .. })));

    // Without the stamp the very same publish starts an instance.
    engine.set_start_admission_shed(false);
    let fired = engine.correlate_message("go", "b", BTreeMap::new(), 0);
    assert_eq!(created(&fired), 1, "{fired:?}");
}

#[test]
fn shed_tick_holds_a_start_timer_armed_until_pressure_clears() {
    let mut engine = Engine::new();
    engine
        .apply_command_at(
            Command::DeployProcess(process_with_timer_start_once()),
            1_000,
        )
        .unwrap();

    engine.set_start_admission_shed(true);
    let fired = engine.trigger_timers(11_000);
    assert!(fired.is_empty(), "{fired:?}");
    let timer = engine.state().start_timers.values().next().unwrap();
    assert_eq!(timer.due_at, Some(11_000), "the one-shot start stays armed");

    // The first tick after pressure clears fires it exactly once.
    engine.set_start_admission_shed(false);
    let fired = engine.trigger_timers(12_000);
    assert_eq!(created(&fired), 1, "{fired:?}");
    assert!(engine.trigger_timers(50_000).is_empty());
}

#[test]
fn shed_tick_still_fires_catch_timers_of_existing_instances() {
    let mut engine = Engine::new();
    let def = ProcessBuilder::new("wait")
        .start_event("s")
        .timer_intermediate_catch_event("t", 1_000)
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    engine
        .apply_command_at(Command::DeployProcess(def), 0)
        .unwrap();
    let instance = engine
        .apply_command_at(Command::create_instance("wait"), 0)
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    engine.set_start_admission_shed(true);
    engine.trigger_timers(1_000);
    assert!(engine.is_completed(instance));
}

#[test]
fn shed_dispatch_is_refused_retryably_and_starts_once_redelivered() {
    let mut target = Engine::with_partition(2);
    target.set_num_partitions(4);
    target
        .apply_command(Command::DeployProcess(process_with_message_start()))
        .unwrap();
    let dispatch = Command::DispatchStartInstance {
        process_id: "order-flow".into(),
        start_element_id: "start".into(),
        variables: BTreeMap::new(),
        tags: Vec::new(),
        business_id: None,
        message_start: None,
        delivery_key: crate::state::types::compose_key(1, 7),
        source_definition_key: 0,
        ack_protocol: true,
    };
    // Only an ack-protocol dispatch is durably re-driven by its sender, so
    // only it may be shed (r4835722751).
    target.set_start_dispatch_ack(true);
    target.set_start_admission_shed(true);
    let err = target.apply_command(dispatch.clone()).unwrap_err();
    assert!(
        matches!(err, EngineError::StartAdmissionShed { .. }),
        "{err:?}"
    );
    assert!(!err.is_environmental(), "deterministic across replicas");
    assert!(target.state().instances.is_empty());

    // The sender's re-drive after pressure clears is a first delivery.
    target.set_start_admission_shed(false);
    let fired = target.apply_command(dispatch.clone()).unwrap();
    assert_eq!(created(&fired), 1, "{fired:?}");
    // And it stays deduplicated, shed or not.
    target.set_start_admission_shed(true);
    let again = target.apply_command(dispatch).unwrap();
    assert_eq!(created(&again), 0, "{again:?}");
}

/// #2277: a legacy unkeyed dispatch (`delivery_key == 0`) has no durable
/// re-drive and its source already consumed the trigger, so shedding must
/// not refuse it — that would lose an admitted start.
#[test]
fn shed_unkeyed_dispatch_is_still_started() {
    let mut target = Engine::with_partition(2);
    target.set_num_partitions(4);
    target
        .apply_command(Command::DeployProcess(process_with_message_start()))
        .unwrap();
    target.set_start_admission_shed(true);
    let fired = target
        .apply_command(Command::DispatchStartInstance {
            process_id: "order-flow".into(),
            start_element_id: "start".into(),
            variables: BTreeMap::new(),
            tags: Vec::new(),
            business_id: None,
            message_start: None,
            delivery_key: 0,
            source_definition_key: 0,
            ack_protocol: false,
        })
        .unwrap();
    assert_eq!(created(&fired), 1, "{fired:?}");
}

#[test]
fn only_start_triggering_commands_are_stamped() {
    assert!(Engine::command_may_start_instances(
        &Command::TriggerTimers { now: 0 }
    ));
    assert!(Engine::command_may_start_instances(
        &Command::correlate_message("go", "k")
    ));
    assert!(!Engine::command_may_start_instances(
        &Command::create_instance("p")
    ));
    assert!(!Engine::command_may_start_instances(
        &Command::complete_job(1)
    ));
}

/// #2277 (r4835722751): a keyed dispatch WITHOUT the ack protocol is not
/// retained as pending by its sender (`start_dispatch::retains_pending`), so
/// a sender restart loses its in-memory retry. Shedding must admit it, like
/// an unkeyed dispatch, rather than lose an already-consumed start.
#[test]
fn shed_keyed_non_ack_dispatch_is_still_started() {
    let mut target = Engine::with_partition(2);
    target.set_num_partitions(4);
    target
        .apply_command(Command::DeployProcess(process_with_message_start()))
        .unwrap();
    target.set_start_admission_shed(true);
    let fired = target
        .apply_command(Command::DispatchStartInstance {
            process_id: "order-flow".into(),
            start_element_id: "start".into(),
            variables: BTreeMap::new(),
            tags: Vec::new(),
            business_id: None,
            message_start: None,
            delivery_key: crate::state::types::compose_key(1, 9),
            source_definition_key: 0,
            ack_protocol: false,
        })
        .unwrap();
    assert_eq!(created(&fired), 1, "{fired:?}");
}
