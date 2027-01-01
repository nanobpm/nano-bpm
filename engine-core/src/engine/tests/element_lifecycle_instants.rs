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

/// #4957: a replicated partition keeps what the log says about each ended
/// element, through a replay and a snapshot, until it is projected.
#[test]
fn a_replicated_partition_keeps_ended_elements_until_they_are_projected() {
    let ended = |e: &Engine| -> Vec<(String, u64, u64, bool)> {
        e.state()
            .ended_elements
            .iter()
            .map(|r| (r.element_id.clone(), r.started_at, r.ended_at, r.completed))
            .collect()
    };
    let mut plain = Engine::new();
    run(&mut plain);
    assert_eq!(ended(&plain), [], "no Raft log, no snapshot to serve");

    let applied = |index| Event::RaftEntryApplied {
        index,
        raft_state: String::new(),
        start_dispatch_rr: 0,
        at_ms: 0,
    };
    let mut engine = Engine::new();
    engine.set_raft_applied(1, String::new(), 0);
    let mut log = vec![applied(1)];
    log.extend(run(&mut engine));
    engine.set_raft_applied(2, String::new(), CANCELLED);
    log.push(applied(2));
    let want = [
        ("start".to_string(), START, START, true),
        ("first".to_string(), START, DONE, true),
        ("second".to_string(), DONE, CANCELLED, false),
    ];
    assert_eq!(ended(&engine), want);

    let mut tail = Engine::new();
    tail.apply_replayed_events(log.clone());
    let restored = Engine::from_snapshot(engine.snapshot());
    for (case, mut engine) in [
        ("live", engine),
        ("replayed", Engine::replay(log)),
        ("tail", tail),
        ("restored", restored),
    ] {
        assert_eq!(ended(&engine), want, "{case}");
        #[cfg(feature = "serde")]
        let digest = crate::digest::full_engine_digest(&engine.snapshot()).expect("digest");
        engine.ended_elements_projected_through(1);
        assert_eq!(ended(&engine), want, "{case}");
        engine.ended_elements_projected_through(2);
        assert_eq!(ended(&engine), [], "{case}");
        // Replicas drop them at different times: their digests still agree.
        #[cfg(feature = "serde")]
        assert_eq!(
            crate::digest::full_engine_digest(&engine.snapshot()).expect("digest"),
            digest,
            "{case}"
        );
    }
}

/// #5018 review: an instance from before definition pinning has key 0, which
/// means "the latest deployment of its process id". Its ended elements name
/// that definition; a pinned instance keeps its own.
#[test]
fn an_ended_element_names_the_definition_a_legacy_instance_resolves_to() {
    for legacy in [false, true] {
        let mut engine = Engine::new();
        engine.set_raft_applied(1, String::new(), 0);
        let deploy = |engine: &mut Engine, definition| {
            engine
                .apply_command_at(Command::DeployProcess(definition), 1)
                .expect("deploy");
            engine.state().processes["p"].key
        };
        let pinned = deploy(&mut engine, two_tasks());
        engine
            .apply_command_at(Command::create_instance("p"), START)
            .expect("create");
        let job = engine.activate_jobs("first", "w", 1, 10, START).remove(0);
        let mut changed = two_tasks();
        changed.name = Some("changed".into());
        let latest = deploy(&mut engine, changed);
        assert_ne!(pinned, latest);
        if legacy {
            let instance = engine.state.instances.get_mut(&job.instance_key);
            instance.expect("live").process_definition_key = 0;
        }
        engine.state.ended_elements.clear();
        engine
            .apply_command_at(Command::cancel_instance(job.instance_key), CANCELLED)
            .expect("cancel");
        let keys: Vec<Key> = engine
            .state()
            .ended_elements
            .iter()
            .map(|r| r.process_definition_key)
            .collect();
        assert_eq!(keys, [if legacy { latest } else { pinned }]);
    }
}

/// #5018 review: deleting an instance's history before it is projected leaves
/// none of its ended elements for a snapshot, live or replayed, and keeps those
/// of other instances. Evicting the instance first changes nothing.
#[test]
fn deleted_history_leaves_no_ended_elements() {
    let instances = |e: &Engine| -> Vec<Key> {
        let snapshot = e.snapshot();
        let ended = snapshot.state.ended_elements.iter();
        ended.map(|r| r.instance_key).collect()
    };
    for evict in [false, true] {
        let mut engine = Engine::new();
        engine.set_raft_applied(1, String::new(), 0);
        let mut log = vec![Event::RaftEntryApplied {
            index: 1,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms: 0,
        }];
        let mut apply = |engine: &mut Engine, command| {
            let events = engine.apply_command_at(command, START).expect("applies");
            log.extend(events.iter().cloned());
            events.iter().find_map(|e| e.instance_key())
        };
        apply(&mut engine, Command::DeployProcess(two_tasks()));
        let deleted = apply(&mut engine, Command::create_instance("p")).expect("created");
        let other = apply(&mut engine, Command::create_instance("p")).expect("created");
        apply(&mut engine, Command::cancel_instance(deleted));
        assert!(instances(&engine).contains(&deleted));
        if evict {
            engine.evict_instances(&[deleted]);
            assert!(instances(&engine).contains(&deleted), "not projected yet");
        }
        let delete = Command::DeleteProcessInstanceHistory {
            instance_key: deleted,
        };
        apply(&mut engine, delete);
        assert_eq!(instances(&engine), [other], "evicted: {evict}");
        assert_eq!(instances(&Engine::replay(log)), [other], "evicted: {evict}");
    }
}

/// #4791: a replica dates an ended process instance with the instant of the
/// Raft entry that ended it, whichever way it got its state, so a member that
/// answers from its engine reports the end date the read model projects.
#[test]
fn every_replica_dates_an_ended_instance_with_its_raft_entry() {
    const PROPOSED: u64 = CANCELLED + 7;
    let ended_at = |e: &Engine| -> Vec<Option<u64>> {
        e.state().instances.values().map(|i| i.ended_at).collect()
    };
    #[cfg(feature = "serde")]
    let mut digests = std::collections::BTreeSet::new();
    for (at_ms, want) in [(PROPOSED, Some(PROPOSED)), (0, None)] {
        let entry = |index, at_ms| Event::RaftEntryApplied {
            index,
            raft_state: String::new(),
            start_dispatch_rr: 0,
            at_ms,
        };
        let mut live = Engine::new();
        live.set_raft_applied(1, String::new(), 1);
        let mut log = vec![entry(1, 1)];
        log.extend(run(&mut live));
        assert_eq!(ended_at(&live), [None], "the instant follows the events");
        live.set_raft_applied(2, String::new(), at_ms);
        log.push(entry(2, at_ms));
        // A later entry does not date it again.
        live.set_raft_applied(3, String::new(), PROPOSED + 1);
        log.push(entry(3, PROPOSED + 1));

        let mut tail = Engine::new();
        tail.apply_replayed_events(log.clone());
        #[cfg(feature = "serde")]
        {
            let json = serde_json::to_string(&live.snapshot()).expect("encode");
            digests.insert(crate::digest::full_engine_digest(&live.snapshot()).expect("digest"));
            assert!(!json.contains("\"ended_at\":null"));
            let decoded = Engine::from_snapshot(serde_json::from_str(&json).expect("decode"));
            assert_eq!(ended_at(&decoded), [want], "decoded");
        }
        for (case, engine) in [
            ("restored", Engine::from_snapshot(live.snapshot())),
            ("live", live),
            ("replayed", Engine::replay(log)),
            ("tail", tail),
        ] {
            assert_eq!(ended_at(&engine), [want], "{case}");
        }
    }

    // A member upgraded after the end has no date. That is no divergence.
    #[cfg(feature = "serde")]
    assert_eq!(digests.len(), 1, "the digest covers the end date");

    let mut alone = Engine::new();
    run(&mut alone);
    assert_eq!(ended_at(&alone), [None], "no Raft log, no entry instant");
}

/// #4791 review: the first Raft entry a partition applies dates the instances it
/// ended too, live and on every replay path. What ended before the partition was
/// replicated did not end in that entry.
#[test]
fn the_first_raft_entry_dates_what_it_ended() {
    const PROPOSED: u64 = CANCELLED + 7;
    let ended_at = |e: &Engine| -> Vec<Option<u64>> {
        e.state().instances.values().map(|i| i.ended_at).collect()
    };
    let mut live = Engine::new();
    live.begin_raft_entry();
    let mut log = run(&mut live);
    live.set_raft_applied(1, String::new(), PROPOSED);
    log.push(Event::RaftEntryApplied {
        index: 1,
        raft_state: String::new(),
        start_dispatch_rr: 0,
        at_ms: PROPOSED,
    });
    let mut tail = Engine::new();
    tail.apply_replayed_events(log.clone());
    for (case, engine) in [
        ("live", live),
        ("replayed", Engine::replay(log)),
        ("tail", tail),
    ] {
        assert_eq!(ended_at(&engine), [Some(PROPOSED)], "{case}");
    }

    let mut alone = Engine::new();
    let log = run(&mut alone);
    for (case, mut engine) in [("live", alone), ("replayed", Engine::replay(log))] {
        engine.begin_raft_entry();
        engine.set_raft_applied(1, String::new(), PROPOSED);
        assert_eq!(
            ended_at(&engine),
            [None],
            "ended before replication: {case}"
        );
    }
}
