//! Element lifecycle records carry the instant they happened (#4906): the
//! element instance's `startDate` and `endDate`.
use super::*;
use crate::{Command, ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY};

const START: u64 = 1_000;
const DONE: u64 = 2_000;
const CANCELLED: u64 = 3_000;

fn two_tasks() -> ProcessDefinition {
    ProcessBuilder::new("p")
        .start_event("start")
        .service_task("first", "first")
        .service_task("second", "second")
        .end_event("end")
        .connect("start", "first")
        .connect("first", "second")
        .connect("second", "end")
        .build()
        .expect("valid process")
}

/// Runs an instance to its second task, then cancels it.
fn run(engine: &mut Engine) -> Vec<Event> {
    let mut log = engine
        .apply_command_at(Command::DeployProcess(two_tasks()), 1)
        .expect("deploy");
    log.extend(
        engine
            .apply_command_at(Command::create_instance("p"), START)
            .expect("create"),
    );
    let job = engine.activate_jobs("first", "w", 1, 10, START).remove(0);
    log.extend(
        engine
            .apply_command_at(Command::complete_job(job.key), DONE)
            .expect("complete"),
    );
    log.extend(
        engine
            .apply_command_at(Command::cancel_instance(job.instance_key), CANCELLED)
            .expect("cancel"),
    );
    log
}

/// `(record, element, instant)` of every record that dates an element.
fn instants(log: &[Event]) -> Vec<(&'static str, &str, u64)> {
    log.iter()
        .filter_map(|e| match e {
            Event::ElementActivating {
                element_id,
                started_at,
                ..
            } => Some(("start", element_id.as_str(), *started_at)),
            Event::ElementCompleted {
                element_id,
                ended_at,
                ..
            } => Some(("completed", element_id.as_str(), *ended_at)),
            Event::ElementTerminated {
                element_id,
                ended_at,
                ..
            } => Some(("terminated", element_id.as_str(), *ended_at)),
            Event::ProcessInstanceTerminated { terminated_at, .. } => {
                Some(("instance", "", *terminated_at))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn lifecycle_records_carry_the_command_instant() {
    let mut engine = Engine::new();
    let log = run(&mut engine);
    assert_eq!(
        instants(&log),
        [
            ("start", "start", START),
            ("completed", "start", START),
            ("start", "first", START),
            ("completed", "first", DONE),
            ("start", "second", DONE),
            ("instance", "", CANCELLED),
        ]
    );
}

/// The state keeps the start of open elements only, through a replay and a
/// snapshot, so a read model seeded from either reports the same date.
#[test]
fn the_state_keeps_the_start_of_open_elements() {
    let mut engine = Engine::new();
    let log = run(&mut engine);
    let open = |e: &Engine| -> Vec<(String, u64)> {
        e.state()
            .instances
            .values()
            .flat_map(|i| {
                assert!(i
                    .element_started_at
                    .keys()
                    .all(|k| i.active.contains_key(k)));
                i.element_started_at
                    .iter()
                    .map(|(k, at)| (i.active[k].to_string(), *at))
            })
            .collect()
    };
    assert_eq!(open(&engine), [], "a terminated instance keeps none");

    let end = log.len() - 1;
    assert!(matches!(log[end], Event::ProcessInstanceTerminated { .. }));
    let replayed = Engine::replay(log[..end].to_vec());
    let want = [("second".to_string(), DONE)];
    assert_eq!(open(&replayed), want);
    assert_eq!(open(&Engine::from_snapshot(replayed.snapshot())), want);
}

/// Until the partition activated the capability, the records keep the shape
/// the previous release writes.
#[test]
fn a_replicated_partition_records_them_only_after_the_latch() {
    for latched in [false, true] {
        let mut engine = Engine::new();
        engine.set_element_lifecycle_instants(false);
        if latched {
            engine
                .state
                .activated_capabilities
                .insert(ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY.into());
        }
        let log = run(&mut engine);
        assert!(instants(&log)
            .iter()
            .all(|(_, _, at)| (*at != 0) == latched));
        #[cfg(feature = "serde")]
        for event in &log {
            let json = serde_json::to_string(event).expect("encode");
            let dated = ["started_at", "ended_at", "terminated_at"]
                .iter()
                .any(|f| json.contains(f));
            assert!(latched || !dated, "{json}");
            let back: Event = serde_json::from_str(&json).expect("decode");
            assert_eq!(&back, event);
        }
    }
}
