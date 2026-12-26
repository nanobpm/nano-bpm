//! `incidents` engine tests (slice 7 of #1201), extracted verbatim.
use super::*;

#[test]
fn inline_script_task_raises_an_incident_when_the_expression_fails_and_recovers() {
    // A script whose FEEL expression cannot evaluate (type error: string + int)
    // raises an ExpressionEvaluation incident and parks the token — matching
    // Zeebe (and nano's exclusive gateway), not a silent pass-through. Fixing
    // the variable and resolving the incident re-evaluates the script, which
    // then writes the result and lets the instance continue.
    let def = ProcessBuilder::new("scripted-fail")
        .start_event("start")
        .script_task("calc", "=assert(n, n instance of number) + 1", "next")
        .service_task("work", "do-work")
        .end_event("end")
        .connect("start", "calc")
        .connect("calc", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();

    let created = engine
        .apply_command(Command::create_instance_with(
            "scripted-fail",
            vars(&[("n", Value::Str("oops".into()))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // The script failed: one active ExpressionEvaluation incident, no job, and
    // the token is parked (the downstream service task never activated).
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kind, state::IncidentKind::ExpressionEvaluation);
    assert_eq!(engine.state().jobs.len(), 0);
    assert!(!engine.is_completed(key));
    let incident_key = engine.incidents()[0].key;

    // Fix the variable to a number and resolve the incident: the script
    // re-evaluates, writes `next`, and the token advances to the service task.
    engine
        .apply_command(Command::set_variables(
            key,
            BTreeMap::from([("n".to_string(), Value::Int(41))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    assert!(engine.instance(key).unwrap().incidents.is_empty());
    assert_eq!(engine.state().jobs.len(), 1);
    assert_eq!(
        engine.instance(key).unwrap().variables.get("next"),
        Some(&Value::Int(42))
    );
}

#[test]
fn should_raise_incident_when_inclusive_split_matches_no_flow() {
    // No condition holds and there is no default flow: the split parks on a
    // NoMatchingSequenceFlow incident rather than silently dropping the token.
    let def = ProcessBuilder::new("inc-stuck")
        .start_event("s")
        .inclusive_gateway("isplit")
        .end_event("hot")
        .connect("s", "isplit")
        .connect_when("isplit", "hot", "temp > 100")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let vars = BTreeMap::from([("temp".to_string(), Value::Int(20))]);
    let events = engine
        .apply_command(Command::create_instance_with("inc-stuck", vars))
        .unwrap();
    let instance_key = events.iter().find_map(|e| e.instance_key()).unwrap();

    assert!(events.iter().any(|e| matches!(
        e,
        Event::IncidentRaised {
            kind: state::IncidentKind::NoMatchingSequenceFlow,
            ..
        }
    )));
    assert!(!engine.is_completed(instance_key));
}

#[test]
fn inclusive_join_incident_redrive_does_not_duplicate_outgoing_routing() {
    // #1168 regression (join redrive / stale bookkeeping). A multi-incoming
    // inclusive gateway that is ALSO a conditional split: both branches arrive,
    // the post-consumption selection matches no flow (and there is no default), so
    // the join parks on a `NoMatchingSequenceFlow` incident. Resolving that
    // incident re-drives `Step::Complete`, which lands in the split-completion
    // path. That path emits `ElementCompleted` but the reducer does NOT clear the
    // join maps on `ElementCompleted`; without an explicit `ParallelJoinReset` the
    // stale open-join entry is fired again by the next arrival and DUPLICATES
    // the outgoing routing. Assert the join routes its outgoing flow exactly once.
    let def = ProcessBuilder::new("inc-redrive")
        .start_event("s")
        .parallel_gateway("psplit")
        .service_task("a", "ja")
        .service_task("b", "jb")
        .inclusive_gateway("join")
        .end_event("out")
        .connect("s", "psplit")
        .connect("psplit", "a")
        .connect("psplit", "b")
        .connect("a", "join")
        .connect("b", "join")
        .connect_when("join", "out", "go")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "inc-redrive",
            BTreeMap::from([("go".to_string(), Value::Bool(false))]),
        ))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // Both branches arrive at the join; with `go=false` the join's single
    // conditional flow matches nothing and no default exists -> incident.
    complete_one(&mut engine, "ja");
    complete_one(&mut engine, "jb");
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "the join must park on a single incident");
    assert_eq!(active[0].kind, state::IncidentKind::NoMatchingSequenceFlow);
    assert!(!engine.is_completed(instance_key));
    let incident_key = engine.incidents()[0].key;

    // Fix the variable and resolve: the join re-selects, now routes `out`, and
    // completes. The stale join bookkeeping must be cleared so it does not fire a
    // second time.
    engine
        .apply_command(Command::set_variables(
            instance_key,
            BTreeMap::from([("go".to_string(), Value::Bool(true))]),
        ))
        .unwrap();
    let resolved = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    let routed = resolved
        .iter()
        .filter(|e| matches!(e, Event::SequenceFlowTaken { from, to, .. } if from == "join" && to == "out"))
        .count();
    assert_eq!(
        routed, 1,
        "the join must route its outgoing flow exactly once on redrive, not duplicate it"
    );
    assert_eq!(
        resolved
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceCompleted { .. }))
            .count(),
        1,
        "the instance must complete exactly once"
    );
    assert!(engine.is_completed(instance_key));
    assert!(engine.active_incidents().is_empty());
}

/// Regression (#1168 debugger observability): a ready inclusive join whose
/// outgoing conditions select no flow raises an `IncidentRaised` instead of
/// taking a flow. Originally this came from a quiescence sweep that bypassed
/// the `StepDriver`; the join is now decided at arrival time inside an ordinary
/// step (#1241), and this guards that the incident is still observed by a
/// `BreakCondition::EveryStep` debug session. It drives the second branch's
/// completion under the debugger and asserts the incident is observed in a
/// pause *delta* (a slice the driver was actually consulted on), not merely
/// present in the final tail.
#[test]
fn inclusive_join_incident_is_observed_by_the_step_driver() {
    let def = ProcessBuilder::new("inc-redrive")
        .start_event("s")
        .parallel_gateway("psplit")
        .service_task("a", "ja")
        .service_task("b", "jb")
        .inclusive_gateway("join")
        .end_event("out")
        .connect("s", "psplit")
        .connect("psplit", "a")
        .connect("psplit", "b")
        .connect("a", "join")
        .connect("b", "join")
        .connect_when("join", "out", "go")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "inc-redrive",
            BTreeMap::from([("go".to_string(), Value::Bool(false))]),
        ))
        .unwrap();

    // First branch arrives at the join via a plain command.
    complete_one(&mut engine, "ja");

    // Drive the SECOND branch's completion under the debugger, single-stepping on
    // every step. Completing `jb` takes the join's last incoming flow: the join
    // consumes its tokens, then raises `NoMatchingSequenceFlow` (go=false, no
    // default) before routing.
    let jb = engine
        .activate_jobs("jb", "test-worker", 10, 60_000, 0)
        .into_iter()
        .next()
        .expect("jb activatable");
    let mut session = engine
        .debug_command_at(
            Command::complete_job(jb.key),
            0,
            vec![BreakCondition::EveryStep],
        )
        .expect("debug complete jb");

    // Walk pause-to-pause; the incident must appear in a pause DELTA (an event
    // slice the driver was actually consulted on), not merely in the final tail.
    let mut incident_observed_at_a_pause = false;
    let mut seen = 0usize;
    while session.is_paused() {
        let delta = &session.log()[seen..];
        if delta
            .iter()
            .any(|e| matches!(e, Event::IncidentRaised { .. }))
        {
            incident_observed_at_a_pause = true;
        }
        seen = session.log().len();
        engine.debug_step(&mut session);
    }
    assert!(
        incident_observed_at_a_pause,
        "EveryStep must observe the inclusive-join incident at a pause boundary"
    );
    // Sanity: the incident really was raised on this run.
    assert!(session
        .log()
        .iter()
        .any(|e| matches!(e, Event::IncidentRaised { .. })));
}

/// Issue #1170 regression — firing an interrupting boundary on a multi-instance
/// body must RESOLVE an incident sitting on the body root itself, not only on
/// its swept descendants. `terminate_subprocess_scope` resolves descendant
/// incidents (`scope_teardown_events` -> `resolve_incidents_on`) but never the
/// scope root, so a body parked on a FAILED start-listener job (a `JobNoRetries`
/// incident) would keep the completed instance carrying a stale incident for a
/// vanished body. Assert the incident is resolved when the boundary fires.
#[test]
fn interrupting_boundary_on_a_multi_instance_body_resolves_a_stale_body_incident() {
    let def = ProcessBuilder::new("mi")
        .start_event("start")
        .service_task("each", "handle")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .timer_boundary_event("timeout", "each", 5_000)
        .end_event("done")
        .end_event("escalated")
        .connect("start", "each")
        .connect("each", "done")
        .connect("timeout", "escalated")
        .with_listeners(
            "each",
            vec![el(ListenerEventType::Start, "mi-start")],
            Vec::new(),
        )
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "mi",
            vars(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // The body parks on its start-listener job; fail it with no retries so the
    // body element instance carries a JobNoRetries incident.
    let listener = engine.activate_jobs("mi-start", "W", 10, 1_000, 0);
    assert_eq!(
        listener.len(),
        1,
        "the body is parked on a start-listener job"
    );
    engine
        .apply_command(Command::fail_job(listener[0].key, 0, "boom"))
        .unwrap();
    assert_eq!(
        engine.active_incidents().len(),
        1,
        "the failed body start-listener job raised an incident on the body"
    );

    // The boundary fires while the body carries that stale incident.
    let fired = engine.trigger_timers(5_000);
    assert!(
        fired
            .iter()
            .any(|e| matches!(e, Event::IncidentResolved { .. })),
        "firing the boundary resolves the incident on the body root"
    );
    assert!(
        engine.active_incidents().is_empty(),
        "no stale incident remains on the vanished body"
    );
    assert!(engine.is_completed(key), "the instance completes (#1170)");
}

/// Issue #1170 regression — an EARLY multi-instance completion (satisfied
/// `completionCondition`) that cancels a still-running MI child parked on a ROOT
/// incident (a service task's `JobNoRetries`) must RESOLVE that incident, not
/// merely cancel the job and complete the child. The early-cancel path sweeps a
/// child's *descendants* (`scope_teardown_events` -> `resolve_incidents_on`) but
/// `cancel_mi_child_events` completes the child ROOT via `ElementCompleted`,
/// which touches no incident state — and `ProcessInstanceCompleted` deliberately
/// RETAINS incidents. Without resolving the child-root incident, the completed
/// instance would carry a stale active incident tied to a removed element that a
/// later external resolve could re-drive against a dead token. Assert the
/// incident is resolved on early completion and no active incident survives.
#[test]
fn early_multi_instance_completion_resolves_a_stale_child_root_incident() {
    // start -> each(MI service "handle", parallel, completionCondition = true)
    //          -> sink -> done. Two items: one child completes (firing the
    // condition) while the sibling is parked on a JobNoRetries incident.
    let def = ProcessBuilder::new("mi-incident-early")
        .start_event("start")
        .service_task("each", "handle")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: Some("=true".to_string()),
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .service_task("sink", "sink-work")
        .end_event("done")
        .connect("start", "each")
        .connect("each", "sink")
        .connect("sink", "done")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "mi-incident-early",
            vars(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let jobs = engine.activate_jobs("handle", "W", 10, 60_000, 0);
    assert_eq!(jobs.len(), 2, "each MI child runs a `handle` job");

    // Park the sibling on a JobNoRetries incident (fail with no retries).
    let parked = jobs[1].key;
    engine
        .apply_command(Command::fail_job(parked, 0, "boom"))
        .unwrap();
    assert_eq!(
        engine.active_incidents().len(),
        1,
        "the failed sibling job raised a root incident on its MI child"
    );

    // Completing the OTHER child satisfies `completionCondition` and ends the
    // body early — the parked sibling child is cancelled AND its stale incident
    // must be resolved, not left tied to the removed element.
    let fired = engine
        .apply_command(Command::complete_job(jobs[0].key))
        .unwrap();
    assert!(
        fired
            .iter()
            .any(|e| matches!(e, Event::IncidentResolved { .. })),
        "the early completion resolves the parked child's root incident (#1170)"
    );
    assert_eq!(
        engine.state().jobs[&parked].state,
        state::JobState::Canceled,
        "the parked sibling job is cancelled, not resurrected by its resolve"
    );
    assert!(
        engine.active_incidents().is_empty(),
        "no stale active incident survives on the removed MI child (#1170)"
    );
    assert!(
        engine.instance(key).unwrap().multi_instances.is_empty(),
        "the loop's runtime record is cleared"
    );
    assert!(
        engine
            .pending_jobs()
            .iter()
            .any(|j| j.job_type == "sink-work"),
        "the early completion advances the body to its outgoing flow (`sink`)"
    );
}

#[test]
fn subprocess_terminate_end_resolves_an_incident_in_its_scope() {
    // A terminate end must resolve an incident parked on a descendant of the
    // torn-down scope. `ElementCompleted` touches no incident state, so without
    // this the instance keeps a stale `hasIncident` for a vanished element and a
    // later external resolve could re-drive the dead token.
    //
    //  sub: sub_start -> split =< work(svc) -> work_end,
    //                             trigger(svc) -> stop(terminate) >
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .parallel_gateway("split")
        .contained_in("split", "sub")
        .service_task("work", "work-job")
        .contained_in("work", "sub")
        .end_event("work_end")
        .contained_in("work_end", "sub")
        .service_task("trigger", "trigger-job")
        .contained_in("trigger", "sub")
        .terminate_end_event("stop")
        .contained_in("stop", "sub")
        .end_event("done")
        .connect("start", "sub")
        .connect("sub_start", "split")
        .connect("split", "work")
        .connect("work", "work_end")
        .connect("split", "trigger")
        .connect("trigger", "stop")
        .connect("sub", "done")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // Fail the work job with no retries left to park an incident in the scope.
    let work_job = engine.activate_jobs("work-job", "W", 10, 60_000, 0)[0].key;
    engine
        .apply_command(Command::fail_job(work_job, 0, "boom"))
        .unwrap();
    assert_eq!(engine.instance(key).unwrap().incidents.len(), 1);

    // The sibling terminate fires when `trigger` completes.
    let events = complete_one(&mut engine, "trigger-job");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::IncidentResolved { .. })),
        "scope teardown must resolve the descendant incident"
    );
    assert!(
        engine.instance(key).unwrap().incidents.is_empty(),
        "the instance must carry no active incident after terminate"
    );
}

#[test]
fn scope_teardown_does_not_resurrect_a_cancelled_incident_job() {
    // Regression: forced scope teardown emits `JobCanceled` and then
    // `IncidentResolved` for the *same* failed job in one batch. `IncidentResolved`
    // must not return the just-cancelled job to `Created`, or the resolution
    // resurrects a job whose element instance is being removed — leaving an
    // activatable job pointing at a dead token. The job must stay `Canceled` and
    // out of the activatable pool.
    //
    //  sub: sub_start -> split =< work(svc) -> work_end,
    //                             trigger(svc) -> stop(terminate) >
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .parallel_gateway("split")
        .contained_in("split", "sub")
        .service_task("work", "work-job")
        .contained_in("work", "sub")
        .end_event("work_end")
        .contained_in("work_end", "sub")
        .service_task("trigger", "trigger-job")
        .contained_in("trigger", "sub")
        .terminate_end_event("stop")
        .contained_in("stop", "sub")
        .end_event("done")
        .connect("start", "sub")
        .connect("sub_start", "split")
        .connect("split", "work")
        .connect("work", "work_end")
        .connect("split", "trigger")
        .connect("trigger", "stop")
        .connect("sub", "done")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
    engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();

    // Fail the work job with no retries left to park an incident on its element.
    let work_job = engine.activate_jobs("work-job", "W", 10, 60_000, 0)[0].key;
    engine
        .apply_command(Command::fail_job(work_job, 0, "boom"))
        .unwrap();
    assert_eq!(
        engine.state().jobs.get(&work_job).unwrap().state,
        state::JobState::Failed
    );

    // The sibling terminate fires when `trigger` completes: it cancels the failed
    // job *and* resolves its incident in the same teardown batch.
    complete_one(&mut engine, "trigger-job");

    let job = engine.state().jobs.get(&work_job).unwrap();
    assert_eq!(
        job.state,
        state::JobState::Canceled,
        "the cancelled job must stay Canceled — incident resolution must not resurrect it"
    );
    assert!(
        engine
            .activate_jobs("work-job", "W2", 10, 60_000, 0)
            .is_empty(),
        "a resurrected job would reappear in the activatable pool against a dead token"
    );
}

#[test]
fn top_level_terminate_end_resolves_a_root_scope_incident_and_completes() {
    // #1085: a top-level terminate end completes the instance (COMPLETED, not
    // TERMINATED). Its `ProcessInstanceCompleted` reducer deliberately does NOT
    // close incidents (a normal completion may retain one), so the terminate end
    // must resolve any incident open on the instance itself — otherwise the
    // dead, completed instance keeps a stale `hasIncident`. The cancelled job's
    // incident resolution must also not resurrect the job.
    //
    //  start -> split =< work(svc, failed w/ incident), trigger(svc) -> stop(terminate) >
    let proc = ProcessBuilder::new("term-incident")
        .start_event("start")
        .parallel_gateway("split")
        .service_task("work", "work-job")
        .service_task("trigger", "trigger-job")
        .terminate_end_event("stop")
        .connect("start", "split")
        .connect("split", "work")
        .connect("split", "trigger")
        .connect("trigger", "stop")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(proc)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("term-incident"))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // Fail the work job with no retries to park an incident on its element.
    let work_job = engine.activate_jobs("work-job", "W", 10, 60_000, 0)[0].key;
    engine
        .apply_command(Command::fail_job(work_job, 0, "boom"))
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1);

    // The sibling terminate fires when `trigger` completes: it cancels the failed
    // job, resolves its incident, and completes the whole instance.
    let events = complete_one(&mut engine, "trigger-job");
    assert!(events.contains(&Event::JobCanceled {
        job_key: work_job,
        instance_key: key,
        canceled_at: 0,
        deadline: None,
    }));
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::IncidentResolved { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::ProcessInstanceCompleted { .. })));

    // The instance is COMPLETED with no lingering active incident, and the
    // cancelled job was not resurrected by the incident resolution.
    assert!(engine.is_completed(key));
    assert!(engine.active_incidents().is_empty());
    assert!(engine.instance(key).unwrap().incidents.is_empty());
    assert_eq!(
        engine.state().jobs.get(&work_job).unwrap().state,
        state::JobState::Canceled
    );
    assert!(engine
        .activate_jobs("work-job", "W2", 10, 60_000, 0)
        .is_empty());
}

#[test]
fn should_raise_an_expression_incident_when_a_condition_cannot_evaluate() {
    // The condition compares a string variable to a number — a FEEL type
    // error — so the gateway raises an ExpressionEvaluation incident rather
    // than silently treating the flow as not taken.
    let def = ProcessBuilder::new("typed")
        .start_event("s")
        .exclusive_gateway("g")
        .end_event("yes_end")
        .connect("s", "g")
        .connect_when("g", "yes_end", "name > 10")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();

    let vars = BTreeMap::from([("name".to_string(), Value::Str("ann".into()))]);
    let created = engine
        .apply_command(Command::create_instance_with("typed", vars))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kind, state::IncidentKind::ExpressionEvaluation);
    assert!(!engine.is_completed(instance_key));
}

// zeebe-cells: incident:CONDITION_ERROR
#[test]
fn should_raise_incident_when_no_exclusive_flow_matches() {
    // Both flows are conditional; neither matches -> incident, token parked.
    let def = ProcessBuilder::new("strict")
        .start_event("s")
        .exclusive_gateway("g")
        .end_event("yes_end")
        .end_event("no_end")
        .connect("s", "g")
        .connect_when("g", "yes_end", "d = true")
        .connect_when("g", "no_end", "d = false")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let vars = BTreeMap::from([("d".to_string(), Value::Int(7))]);
    let events = engine
        .apply_command(Command::create_instance_with("strict", vars))
        .unwrap();
    let instance_key = events.iter().find_map(|e| e.instance_key()).unwrap();

    assert!(!engine.is_completed(instance_key));
    assert!(events
        .iter()
        .any(|e| matches!(e, Event::IncidentRaised { .. })));
    assert_eq!(engine.instance(instance_key).unwrap().incidents.len(), 1);
}

// zeebe-cells: incident:JOB_NO_RETRIES
#[test]
fn should_raise_an_incident_when_a_job_fails_with_no_retries_left() {
    // given an activated job
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("order"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let job_key = engine.activate_jobs("payment", "A", 10, 60_000, 0)[0].key;

    // when the worker fails it with no retries left
    let events = engine
        .apply_command(Command::fail_job(job_key, 0, "boom"))
        .unwrap();

    // then an incident is raised, the job parks, and it is not activatable
    assert!(events.iter().any(|e| matches!(
        e,
        Event::IncidentRaised { reason, .. } if reason == "boom"
    )));
    assert_eq!(engine.instance(instance_key).unwrap().incidents.len(), 1);
    assert!(engine.pending_jobs().is_empty());
    assert!(engine
        .activate_jobs("payment", "B", 10, 60_000, 100)
        .is_empty());

    // and the parked job can no longer be completed
    let err = engine
        .apply_command(Command::complete_job(job_key))
        .unwrap_err();
    assert_eq!(err, EngineError::JobNotActive { job_key });
}

#[test]
fn should_recover_a_parked_job_by_updating_retries_and_resolving_its_incident() {
    // given a job parked on a no-retries incident
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("order"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let job_key = engine.activate_jobs("payment", "A", 10, 60_000, 0)[0].key;
    let raised = engine
        .apply_command(Command::fail_job(job_key, 0, "boom"))
        .unwrap();
    let incident_key = raised
        .iter()
        .find_map(|e| match e {
            Event::IncidentRaised { incident_key, .. } => Some(*incident_key),
            _ => None,
        })
        .unwrap();

    // when resolving before retries are restored, it is rejected
    let err = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap_err();
    assert!(matches!(
        err,
        EngineError::IncidentNotResolvable { incident_key: k, .. } if k == incident_key
    ));

    // when retries are updated and the incident resolved
    engine
        .apply_command(Command::update_job_retries(job_key, 2))
        .unwrap();
    let resolved = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    // then the incident is retained as resolved and the job is activatable again
    assert!(resolved
        .iter()
        .any(|e| matches!(e, Event::IncidentResolved { .. })));
    assert_eq!(
        engine.incident(incident_key).unwrap().state,
        state::IncidentState::Resolved
    );
    assert!(engine.instance(instance_key).unwrap().incidents.is_empty());

    // and a worker can pick it up and drive the instance to completion
    let job_key2 = engine.activate_jobs("payment", "B", 1, 60_000, 100)[0].key;
    assert_eq!(job_key2, job_key);
    engine
        .apply_command(Command::complete_job(job_key))
        .unwrap();
    assert!(engine.is_completed(instance_key));
}

#[test]
fn should_reject_resolving_an_unknown_incident() {
    let mut engine = Engine::new();
    let err = engine
        .apply_command(Command::resolve_incident(999))
        .unwrap_err();
    assert_eq!(err, EngineError::IncidentNotFound { incident_key: 999 });
}

#[test]
fn should_re_raise_a_gateway_incident_when_resolution_still_finds_no_flow() {
    // A non-job incident (no matching exclusive flow) is resolved by
    // re-evaluating the gateway. With the variables unchanged it still
    // matches nothing, so resolution retries the work and a *fresh* incident
    // is raised — the token stays parked rather than silently vanishing.
    let def = ProcessBuilder::new("strict")
        .start_event("s")
        .exclusive_gateway("g")
        .end_event("yes_end")
        .connect("s", "g")
        .connect_when("g", "yes_end", "d = true")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let vars = BTreeMap::from([("d".to_string(), Value::Bool(false))]);
    let created = engine
        .apply_command(Command::create_instance_with("strict", vars))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let original = engine.incidents()[0].key;
    assert!(engine.incident(original).unwrap().job_key.is_none());

    // when resolved (the gateway is re-evaluated)
    engine
        .apply_command(Command::resolve_incident(original))
        .unwrap();

    // then the original incident is retained as resolved and a new active one
    // replaces it, and the instance has still not completed.
    assert_eq!(
        engine.incident(original).unwrap().state,
        state::IncidentState::Resolved
    );
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_ne!(active[0].key, original);
    assert_eq!(active[0].kind, state::IncidentKind::NoMatchingSequenceFlow);
    assert_eq!(engine.instance(instance_key).unwrap().incidents.len(), 1);
    assert!(!engine.is_completed(instance_key));
}

#[test]
fn should_recover_a_gateway_incident_after_fixing_variables() {
    // given an exclusive gateway parked on a no-matching-flow incident
    let def = ProcessBuilder::new("strict")
        .start_event("s")
        .exclusive_gateway("g")
        .end_event("yes_end")
        .connect("s", "g")
        .connect_when("g", "yes_end", "d = true")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let vars = BTreeMap::from([("d".to_string(), Value::Bool(false))]);
    let created = engine
        .apply_command(Command::create_instance_with("strict", vars))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let incident_key = engine.incidents()[0].key;

    // when the operator fixes the variable then resolves the incident
    engine
        .apply_command(Command::set_variables(
            instance_key,
            BTreeMap::from([("d".to_string(), Value::Bool(true))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    // then the gateway re-evaluates, matches, and the instance completes; the
    // incident is retained as resolved
    assert_eq!(
        engine.incident(incident_key).unwrap().state,
        state::IncidentState::Resolved
    );
    assert!(engine.instance(instance_key).unwrap().incidents.is_empty());
    assert!(engine.is_completed(instance_key));
}

#[test]
fn should_retry_the_service_task_when_an_unhandled_error_incident_is_resolved() {
    // given a service task whose worker threw an uncaught business error,
    // parking the token on an unhandled-error incident
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("order"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let job_key = engine.activate_jobs("payment", "A", 10, 60_000, 0)[0].key;
    let raised = engine
        .apply_command(Command::throw_job_error(job_key, "BOOM", "no boundary"))
        .unwrap();
    let incident_key = raised
        .iter()
        .find_map(|e| match e {
            Event::IncidentRaised { incident_key, .. } => Some(*incident_key),
            _ => None,
        })
        .unwrap();
    assert!(engine.pending_jobs().is_empty());

    // when the incident is resolved
    let resolved = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    // then a fresh job is created for the still-active service task, and a
    // worker can activate and complete it to drive the instance home.
    assert!(resolved
        .iter()
        .any(|e| matches!(e, Event::JobCreated { .. })));
    assert_eq!(
        engine.incident(incident_key).unwrap().state,
        state::IncidentState::Resolved
    );
    assert_eq!(engine.pending_jobs().len(), 1);
    let retry = engine.activate_jobs("payment", "B", 1, 60_000, 100);
    assert_eq!(retry.len(), 1);
    assert_ne!(retry[0].key, job_key);
    engine
        .apply_command(Command::complete_job(retry[0].key))
        .unwrap();
    assert!(engine.is_completed(instance_key));
}

#[test]
fn should_stamp_an_incident_with_the_command_clock() {
    // given a parked job-incident raised at a known instant
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    engine
        .apply_command(Command::create_instance("order"))
        .unwrap();
    let job_key = engine.activate_jobs("payment", "A", 10, 60_000, 0)[0].key;

    // when failed with no retries at now = 1_700_000_000_000
    let raised = engine
        .apply_command_at(Command::fail_job(job_key, 0, "boom"), 1_700_000_000_000)
        .unwrap();
    let incident_key = raised
        .iter()
        .find_map(|e| match e {
            Event::IncidentRaised { incident_key, .. } => Some(*incident_key),
            _ => None,
        })
        .unwrap();

    // then the incident records that instant
    assert_eq!(
        engine.incident(incident_key).unwrap().created_at,
        1_700_000_000_000
    );
}

#[test]
fn should_retain_a_resolved_incident_as_an_audit_record() {
    // given a parked job-incident
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("order"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let job_key = engine.activate_jobs("payment", "A", 10, 60_000, 0)[0].key;
    let raised = engine
        .apply_command(Command::fail_job(job_key, 0, "boom"))
        .unwrap();
    let incident_key = raised
        .iter()
        .find_map(|e| match e {
            Event::IncidentRaised { incident_key, .. } => Some(*incident_key),
            _ => None,
        })
        .unwrap();
    engine
        .apply_command(Command::update_job_retries(job_key, 2))
        .unwrap();

    // when resolved with an operation reference at a known instant
    engine
        .apply_command_records_at(
            Command::resolve_incident(incident_key),
            1_700_000_000_500,
            Some(4242),
        )
        .unwrap();

    // then the record is retained as resolved with audit metadata
    let incident = engine.incident(incident_key).unwrap();
    assert_eq!(incident.state, state::IncidentState::Resolved);
    assert_eq!(incident.resolved_at, Some(1_700_000_000_500));
    assert_eq!(incident.operation_reference, Some(4242));
    // and it no longer counts as active, so the instance has no open incident
    assert!(engine.active_incidents().is_empty());
    assert!(engine.instance(instance_key).unwrap().incidents.is_empty());

    // and resolving it again is rejected (already resolved)
    let err = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap_err();
    assert!(matches!(
        err,
        EngineError::IncidentNotResolvable { incident_key: k, .. } if k == incident_key
    ));
}

// zeebe-cells: incident:UNHANDLED_ERROR_EVENT
#[test]
fn should_raise_an_incident_when_a_thrown_error_is_unhandled() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process_with_error_boundary()))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("payment"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let job_key = engine.activate_jobs("payment", "w", 1, 60_000, 0)[0].key;

    // when the worker throws an error no boundary catches
    let events = engine
        .apply_command(Command::throw_job_error(job_key, "UNKNOWN", "boom"))
        .unwrap();

    // then an incident is raised and the instance does not complete
    assert!(events.iter().any(|e| matches!(
        e,
        Event::IncidentRaised { reason, .. } if reason.contains("UNKNOWN")
    )));
    assert!(!engine.is_completed(instance_key));
    assert_eq!(engine.instance(instance_key).unwrap().incidents.len(), 1);
}

#[test]
fn should_raise_an_incident_when_a_subprocess_error_is_unhandled() {
    // A sub-process with no error boundary: an error thrown inside is
    // unhandled and parks on an incident (the instance does not complete).
    let def = ProcessBuilder::new("sub-plain")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .service_task("inner", "work")
        .contained_in("inner", "sub")
        .end_event("sub_end")
        .contained_in("sub_end", "sub")
        .end_event("done")
        .connect("start", "sub")
        .connect("sub_start", "inner")
        .connect("inner", "sub_end")
        .connect("sub", "done")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("sub-plain"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let job_key = engine.activate_jobs("work", "w", 1, 60_000, 0)[0].key;

    let events = engine
        .apply_command(Command::throw_job_error(job_key, "BOOM", "kaboom"))
        .unwrap();

    assert!(events.iter().any(|e| matches!(
        e,
        Event::IncidentRaised { reason, .. } if reason.contains("BOOM")
    )));
    assert!(!engine.is_completed(instance_key));
    assert_eq!(engine.instance(instance_key).unwrap().incidents.len(), 1);
}

#[test]
fn cancel_closes_an_active_incident() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    let instance_key = engine
        .apply_command(Command::create_instance("order"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    // Drive the job to a no-retries incident.
    let job = engine
        .activate_jobs("payment", "w", 1, 60_000, 0)
        .into_iter()
        .next()
        .unwrap();
    engine
        .apply_command(Command::fail_job(job.key, 0, "boom"))
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1);

    engine
        .apply_command(Command::cancel_instance(instance_key))
        .unwrap();

    // The incident is closed and the parked job is cancelled.
    assert!(engine.active_incidents().is_empty());
    assert_eq!(
        engine.job(job.key).unwrap().state,
        state::JobState::Canceled
    );
    assert_eq!(
        engine.instance(instance_key).unwrap().state,
        ProcessInstanceState::Terminated
    );
}

#[test]
fn a_failing_called_element_expression_raises_an_expression_evaluation_incident() {
    // When `zeebe:calledElement` is a FEEL expression (leading `=`) that cannot
    // be evaluated (missing var, parse error, non-string result), the incident
    // must describe the *expression* failure — not masquerade as an "unknown
    // called process '=…'" lookup miss, which points diagnosis at the wrong
    // thing. Here `=calleeName` references an unbound variable, so evaluation
    // fails and no callee id is ever resolved.
    let orchestrator = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "=calleeName")
        .end_event("end")
        .connect("start", "c1")
        .connect("c1", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(phase_process("phase", "work")))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(orchestrator))
        .unwrap();

    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "the failed expression parks one incident");
    assert_eq!(active[0].kind, state::IncidentKind::ExpressionEvaluation);
    let reason = &active[0].reason;
    assert!(
        reason.contains("calledElement") && reason.contains("=calleeName"),
        "incident should name the failing calledElement expression, got: {reason}"
    );
    assert!(
        !reason.contains("unknown called process"),
        "expression failure must not be reported as an unknown-process lookup, got: {reason}"
    );
    // No child instance was spawned and the parent did not complete.
    assert!(!engine.is_completed(parent_key));
    assert!(engine
        .state()
        .instances
        .values()
        .all(|i| i.parent_process_instance_key != Some(parent_key)));
}

// zeebe-cells: incident:CALLED_ELEMENT_ERROR
#[test]
fn an_unknown_called_process_raises_a_called_element_incident_not_expression_eval() {
    // A call activity whose (literal) `calledElement` process id is not deployed
    // is a missing-definition / execution problem, NOT a FEEL/type failure. It
    // must be classified as `CalledElementError` (C8 `CALLED_ELEMENT_ERROR`), so
    // clients filtering incidents by `errorType` can distinguish a missing callee
    // from a genuine expression-evaluation failure (`EXTRACT_VALUE_ERROR`).
    let orchestrator = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "definitely-not-deployed")
        .end_event("end")
        .connect("start", "c1")
        .connect("c1", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(orchestrator))
        .unwrap();

    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "the unknown callee parks one incident");
    assert_eq!(
        active[0].kind,
        state::IncidentKind::CalledElementError,
        "an unknown called process must be a CalledElementError, not ExpressionEvaluation"
    );
    assert!(
        active[0].reason.contains("unknown called process"),
        "incident should name the missing callee, got: {}",
        active[0].reason
    );
    assert!(!engine.is_completed(parent_key));
}

#[test]
fn input_mapping_eval_failure_raises_io_mapping_incident_and_no_job() {
    // #939: an input `zeebe:ioMapping` whose SOURCE fails to evaluate (here
    // `=x + 1` with `x` bound to a string — a FEEL type error, not a bare
    // missing reference) must raise an `IO_MAPPING_ERROR` incident and PARK the
    // element ACTIVATED — no job, no silent proceed with the target unset.
    // Before the fix the failure was swallowed (`continue`) and the token sailed
    // on. Fixing the variable and resolving the incident re-drives the activation
    // body, which re-applies the now-valid mapping and creates the job.
    let def = ProcessBuilder::new("io-in-fail")
        .start_event("s")
        .service_task("t", "work")
        .with_io(
            "t",
            crate::model::IoMapping {
                inputs: vec![crate::model::Mapping {
                    source: "=assert(x, x instance of number) + 1".to_string(),
                    target: "y".to_string(),
                }],
                outputs: Vec::new(),
            },
        )
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let key = engine
        .apply_command(Command::create_instance_with(
            "io-in-fail",
            vars(&[("x", Value::Str("oops".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // The input mapping failed: exactly one active IoMapping incident, no job,
    // and the token is parked (the service task never enacted its behaviour).
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert_eq!(engine.state().jobs.len(), 0, "no job while parked");
    assert!(!engine.is_completed(key));
    let incident_key = engine.incidents()[0].key;

    // Fix `x` to a number and resolve: the activation body re-runs, the mapping
    // now evaluates (`y = 42`), and the job is created with the mapped variable.
    engine
        .apply_command(Command::set_variables(
            key,
            BTreeMap::from([("x".to_string(), Value::Int(41))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    assert!(engine.instance(key).unwrap().incidents.is_empty());
    assert_eq!(engine.state().jobs.len(), 1, "job created on resolution");
    let job = &engine.activate_jobs("work", "w", 1, 60_000, 0)[0];
    assert_eq!(job.variables.get("y"), Some(&Value::Int(42)));
}

#[test]
fn output_mapping_eval_failure_raises_incident_and_does_not_complete() {
    // #939: an output `zeebe:ioMapping` whose SOURCE fails to evaluate at
    // completion must raise an incident and hold the element in the COMPLETING
    // phase rather than completing it with the target silently unset. Resolution
    // re-drives `Complete`, re-evaluating the mapping against the (now-fixed)
    // variables without re-running the job.
    let def = ProcessBuilder::new("io-out-fail")
        .start_event("s")
        .service_task("t", "work")
        .with_io(
            "t",
            crate::model::IoMapping {
                inputs: Vec::new(),
                outputs: vec![crate::model::Mapping {
                    source: "=assert(bad, bad instance of number) + 1".to_string(),
                    target: "approved".to_string(),
                }],
            },
        )
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let key = engine
        .apply_command(Command::create_instance_with(
            "io-out-fail",
            vars(&[("bad", Value::Str("oops".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let job_key = engine.activate_jobs("work", "w", 1, 60_000, 0)[0].key;
    engine
        .apply_command(Command::complete_job(job_key))
        .unwrap();

    // The output mapping failed: one active `IoMapping` incident (output-phase,
    // distinguished by `redrive: Completion`; REST `IO_MAPPING_ERROR` — matching
    // Zeebe, which raises `IO_MAPPING_ERROR` for both input and output mapping
    // failures), and the element has NOT completed.
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert!(
        !engine.is_completed(key),
        "must not complete on eval failure"
    );
    let incident_key = engine.incidents()[0].key;

    // Fix `bad` and resolve: `Complete` re-drives, the mapping evaluates
    // (`approved = 42`), and the instance runs to completion.
    engine
        .apply_command(Command::set_variables(
            key,
            BTreeMap::from([("bad".to_string(), Value::Int(41))]),
        ))
        .unwrap();
    let events = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(engine.instance(key).unwrap().incidents.is_empty());
    assert!(engine.is_completed(key), "completes after resolution");
    assert_eq!(
        merged_var(&events, "approved"),
        Some(Value::Int(42)),
        "output mapping should surface approved=42; events: {events:?}"
    );
}

// zeebe-cells: incident:IO_MAPPING_ERROR
#[test]
fn message_catch_output_mapping_incident_resolves_via_complete_not_reopen() {
    // Regression: an OUTPUT `zeebe:ioMapping` failure on a message intermediate
    // catch event parks the token in the COMPLETING phase *after* the message
    // has already been correlated and consumed. Resolving the incident must
    // re-drive `Complete` (re-projecting the now-fixed output mapping for the
    // same token), NOT `ReopenCatch` — reopening the subscription would strand
    // the token waiting for a *second* message that will never arrive.
    // `ReopenCatch` is reserved for correlation-key (ACTIVATING) failures, which
    // surface as `ExpressionEvaluation`, never as an output-phase `IoMapping`.
    let def = ProcessBuilder::new("msg-out-fail")
        .start_event("s")
        .message_intermediate_catch_event("await", "approve", "orderId")
        .with_io(
            "await",
            crate::model::IoMapping {
                inputs: Vec::new(),
                outputs: vec![crate::model::Mapping {
                    source: "=assert(bad, bad instance of number) + 1".to_string(),
                    target: "approved".to_string(),
                }],
            },
        )
        .end_event("e")
        .connect("s", "await")
        .connect("await", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let key = engine
        .apply_command(Command::create_instance_with(
            "msg-out-fail",
            vars(&[
                ("orderId", Value::Str("A".into())),
                ("bad", Value::Str("oops".into())),
            ]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    // Parked on one open message subscription.
    let subs = engine.message_subscriptions();
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0].state, state::MessageSubscriptionState::Open);

    // Correlating drives completion, which applies the output mapping
    // `=bad + 1` (string + int) and fails: one output-phase `IoMapping` incident,
    // the token held in COMPLETING, and the subscription already consumed.
    engine.correlate_message("approve", "A", BTreeMap::new(), 0);
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert!(
        !engine.is_completed(key),
        "must not complete on eval failure"
    );
    assert!(
        engine
            .message_subscriptions()
            .iter()
            .all(|s| s.state != state::MessageSubscriptionState::Open),
        "the correlated subscription is consumed, not left open"
    );
    let incident_key = engine.incidents()[0].key;

    // Fix `bad` and resolve. The regression: resolution must re-drive `Complete`
    // (the token runs to completion), not `ReopenCatch` (which would open a
    // fresh subscription and never complete for lack of a second message).
    engine
        .apply_command(Command::set_variables(
            key,
            BTreeMap::from([("bad".to_string(), Value::Int(41))]),
        ))
        .unwrap();
    let events = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    assert!(engine.instance(key).unwrap().incidents.is_empty());
    assert!(
        engine.is_completed(key),
        "message-catch output-mapping incident must resolve by completing the \
         token, not reopening the catch; events: {events:?}"
    );
    assert!(
        engine
            .message_subscriptions()
            .iter()
            .all(|s| s.state != state::MessageSubscriptionState::Open),
        "resolution must not reopen the message subscription"
    );
    assert_eq!(
        merged_var(&events, "approved"),
        Some(Value::Int(42)),
        "output mapping should surface approved=42; events: {events:?}"
    );
}

#[test]
fn subprocess_output_mapping_eval_failure_raises_io_mapping_incident() {
    // #939 parity (ports Zeebe `OutputMappingIncidentTest` to a scoped element):
    // an OUTPUT `zeebe:ioMapping` failure on a *sub-process* (not the mainstream
    // service-task path) must raise the `IoMapping` incident kind (REST
    // `IO_MAPPING_ERROR` — the same taxonomy Zeebe raises for both input and
    // output mapping failures) and hold the sub-process in COMPLETING rather than
    // completing it with the target silently unset. This locks the taxonomy
    // relabel across every output path, not just the mainstream element.
    //
    // Recovery is phase-driven (#946): the incident's `Completion` re-drive
    // re-projects the now-fixed output mapping via `Complete` — the same
    // lifecycle as the mainstream output path — without re-running the inner job.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(subprocess_with_input_mapping(vec![
            crate::model::Mapping {
                source: "=assert(bad, bad instance of number) + 1".to_string(),
                target: "exported".to_string(),
            },
        ])))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "sub-scope",
            vars(&[("seed", Value::Int(4)), ("bad", Value::Str("oops".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    // Completing the inner job drives the sub-process into its output-mapping
    // projection, which fails on `=bad + 1` (string + int).
    let _ = complete_one(&mut engine, "work");

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(
        active[0].kind,
        state::IncidentKind::IoMapping,
        "a sub-process output-mapping failure must raise IO_MAPPING_ERROR, not EXTRACT_VALUE_ERROR",
    );
    assert_eq!(
        active[0].element_id, "sub",
        "the incident parks on the sub-process, not the inner task"
    );
    assert_eq!(
        active[0].redrive,
        Some(state::IoMappingRedrive::Completion),
        "a sub-process output failure re-drives the completion phase",
    );
    assert!(
        !engine.is_completed(inst),
        "the process must not complete while the output mapping is unresolved"
    );

    // Fix `bad` in the sub-process's own scope and resolve. A sub-process
    // projects its output mapping in the drain sweep
    // (`complete_drained_subprocesses`), not `complete`, so its `Completion`
    // re-drive is owned by that sweep rather than a `Complete` step: resolution
    // clears the incident (it does NOT re-drive `Complete`, which would
    // re-evaluate against the already-torn-down inner scope and re-raise a bogus
    // incident) and the instance runs to completion.
    let sub_scope = active[0].element_instance_key;
    let incident_key = active[0].key;
    engine
        .apply_command(Command::set_variables_scoped(
            sub_scope,
            BTreeMap::from([("bad".to_string(), Value::Int(41))]),
            true,
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(engine.instance(inst).unwrap().incidents.is_empty());
    assert!(
        engine.is_completed(inst),
        "resolving the sub-process output incident clears the block and the \
         instance completes without a spurious re-raised incident"
    );
}

#[test]
fn multi_instance_body_input_mapping_genuine_failure_raises_incident_and_recovers() {
    // #946 item 2a: a MI *body* input mapping that fails for a reason NOT tied to
    // a per-child binding (`loopCounter` / `inputElement`) is a GENUINE failure —
    // it must raise `IO_MAPPING_ERROR` and spawn no children, rather than
    // `.unwrap_or_default()`-swallowing the error into an empty collection.
    // Resolution re-drives the body activation (`MiBodyActivation`).
    let def = ProcessBuilder::new("mi-body-in")
        .start_event("start")
        .service_task("each", "handle")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: None,
                output_element: None,
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .with_io(
            "each",
            crate::model::IoMapping {
                // Does NOT reference a per-child binding ⇒ evaluated at the body
                // level; `badFactor` is a string, so it fails genuinely.
                inputs: vec![crate::model::Mapping {
                    source: "=assert(badFactor, badFactor instance of number) + 1".to_string(),
                    target: "scaled".to_string(),
                }],
                outputs: Vec::new(),
            },
        )
        .end_event("end")
        .connect("start", "each")
        .connect("each", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "mi-body-in",
            vars(&[
                ("items", Value::List(vec![Value::Int(10), Value::Int(20)])),
                ("badFactor", Value::Str("oops".into())),
            ]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert_eq!(
        active[0].redrive,
        Some(state::IoMappingRedrive::MiBodyActivation),
        "a genuine MI body input failure re-drives the body activation",
    );
    assert_eq!(active[0].element_id, "each");
    assert_eq!(
        engine.state().jobs.len(),
        0,
        "no children fanned out on a genuine body input failure"
    );
    let incident_key = engine.incidents()[0].key;

    // Fix `badFactor` and resolve: the body fans out its two children (jobs).
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("badFactor".to_string(), Value::Int(5))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(engine.instance(inst).unwrap().incidents.is_empty());
    let jobs = engine.activate_jobs("handle", "w", 10, 60_000, 0);
    assert_eq!(
        jobs.len(),
        2,
        "both children fan out once the body re-drives"
    );
}

#[test]
fn multi_instance_body_does_not_reapply_output_mappings_at_body_completion() {
    // #1999 (supersedes #946 item 2b): Zeebe applies an MI activity's
    // `zeebe:output` mappings per INNER instance only;
    // `MultiInstanceBodyProcessor.onComplete` propagates just the
    // `outputCollection`. So an EMPTY loop (no inner instance) never evaluates
    // the mapping: a source that would fail raises NO incident, the target is
    // never written, and the body completes with `results = []`.
    let def = ProcessBuilder::new("mi-body-out")
        .start_event("start")
        .service_task("each", "handle")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: Some("results".to_string()),
                output_element: Some("=item".to_string()),
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .with_io(
            "each",
            crate::model::IoMapping {
                inputs: Vec::new(),
                // Would fail (`badOut` is a string) — but is never evaluated.
                outputs: vec![crate::model::Mapping {
                    source: "=assert(badOut, badOut instance of number) + 1".to_string(),
                    target: "summary".to_string(),
                }],
            },
        )
        .end_event("end")
        .connect("start", "each")
        .connect("each", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    // An EMPTY input collection: the body drains straight to its output
    // aggregation with no per-child evaluation in between.
    let events = engine
        .apply_command(Command::create_instance_with(
            "mi-body-out",
            vars(&[
                ("items", Value::List(Vec::new())),
                ("badOut", Value::Str("oops".into())),
            ]),
        ))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();

    assert!(
        engine.active_incidents().is_empty(),
        "the body must not evaluate the activity's output mapping: {:?}",
        engine.active_incidents()
    );
    assert!(engine.is_completed(inst), "the empty loop completes");
    assert_eq!(
        merged_var(&events, "summary"),
        None,
        "no body-level output mapping; events: {events:?}"
    );
}

#[test]
fn bare_missing_var_input_mapping_assigns_null_without_incident() {
    // Scope guard for #939: a bare reference to a MISSING variable (`=missing`)
    // is FEEL `null` (an `Ok`), NOT an evaluation failure — it must still assign
    // the target as `null` and raise NO incident. Only a source that genuinely
    // errors (parse/type error, operation on a missing value) halts the element.
    let def = ProcessBuilder::new("io-in-null")
        .start_event("s")
        .service_task("t", "work")
        .with_io(
            "t",
            crate::model::IoMapping {
                inputs: vec![crate::model::Mapping {
                    source: "=missing".to_string(),
                    target: "y".to_string(),
                }],
                outputs: Vec::new(),
            },
        )
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let _ = create_instance_key(&mut engine, "io-in-null");
    assert!(
        engine.active_incidents().is_empty(),
        "a bare missing-var input (FEEL null) must not raise an incident"
    );
    let job = &engine.activate_jobs("work", "w", 1, 60_000, 0)[0];
    assert_eq!(
        job.variables.get("y"),
        Some(&Value::Null),
        "the target is assigned null, not dropped"
    );
}

// zeebe-cells: incident:CALLED_DECISION_ERROR
#[test]
fn business_rule_task_unknown_decision_raises_incident() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(brt_process(
            "missing",
            Some("out".to_string()),
        )))
        .unwrap();
    let events = engine
        .apply_command(Command::create_instance_with("brt", BTreeMap::new()))
        .unwrap();
    let inst = events.iter().find_map(|e| e.instance_key()).unwrap();

    // An incident was raised and the instance is still active (parked).
    assert!(events.iter().any(|e| matches!(
        e,
        Event::IncidentRaised {
            kind: crate::state::IncidentKind::DecisionEvaluation,
            ..
        }
    )));
    assert_eq!(
        engine.instance(inst).map(|i| i.state),
        Some(ProcessInstanceState::Active)
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_output_collection_non_array_target_raises_extract_value_incident() {
    // Zeebe (AdHocSubProcessOutputCollectionBehavior.appendToOutputCollection)
    // raises EXTRACT_VALUE_ERROR when the target is not an array. nano used to
    // silently accumulate into its hidden Vec and overwrite the scalar at
    // completion. The type guard must reject it instead — and for full parity it
    // DEFERS the tool's completion: the incident sits on the TOOL child (so
    // resolving it retries the append), the tool stays active with its scope
    // intact, and the scalar target is left uncorrupted.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_non_array_output_collection_process(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;
    // The container input mapping overwrote the seeded array with a scalar.
    assert_eq!(
        container_output_collection(&engine, inst, container, "results"),
        Some(Value::Int(5)),
        "input mapping set results to a non-array before any tool ran",
    );

    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    let tool = engine
        .activate_jobs("tool", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("tool job");
    let mut vars = BTreeMap::new();
    vars.insert("result".to_string(), Value::Str("x".to_string()));
    engine
        .apply_command(Command::complete_job_with(tool.key, vars))
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "exactly one incident raised");
    assert_eq!(
        active[0].kind,
        state::IncidentKind::ExpressionEvaluation,
        "non-array outputCollection maps to the EXTRACT_VALUE_ERROR taxonomy",
    );
    assert_eq!(
        active[0].element_id, "toolA",
        "incident sits on the tool child, so resolving it re-drives the append",
    );
    assert_eq!(
        active[0].element_instance_key, tool.element_instance_key,
        "incident is parked on the tool's element instance, not the container",
    );
    // The scalar is left untouched — no silent corruption into a list.
    assert_eq!(
        container_output_collection(&engine, inst, container, "results"),
        Some(Value::Int(5)),
        "the non-array target is not overwritten by a phantom collection",
    );
    assert!(
        !engine.is_completed(inst),
        "container parks on the incident"
    );
    // The tool's completion is DEFERRED (no `AdHocToolCompleted` emitted): it
    // stays in the container's `active` set with its local scope intact so that
    // resolving the incident retries the append against the corrected target —
    // nothing is discarded.
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert!(
        adhoc.active.contains(&tool.element_instance_key),
        "the tool stays active while parked on the incident",
    );
}

#[test]
fn adhoc_output_collection_incident_resolution_retries_the_append() {
    // Full Zeebe parity for the EXTRACT_VALUE_ERROR incident: it is recoverable.
    // After correcting the `outputCollection` target to an array and resolving
    // the incident, the deferred tool completion is re-driven — its output is
    // appended and the tool drains — exactly like Zeebe's retry-on-resolve.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_non_array_output_collection_process(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    let tool = engine
        .activate_jobs("tool", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("tool job");
    let mut vars = BTreeMap::new();
    vars.insert("result".to_string(), Value::Str("x".to_string()));
    engine
        .apply_command(Command::complete_job_with(tool.key, vars))
        .unwrap();

    let incident = engine.active_incidents()[0].clone();
    assert_eq!(incident.element_id, "toolA", "parked on the tool child");

    // Correct the target: overwrite the scalar with an empty array in the
    // container's local scope (as an operator would via SetVariables).
    engine
        .apply_command(Command::set_variables_scoped(
            container,
            BTreeMap::from([("results".to_string(), Value::List(Vec::new()))]),
            true,
        ))
        .unwrap();
    // Resolve the incident → the deferred tool completion is re-driven.
    engine
        .apply_command(Command::resolve_incident(incident.key))
        .unwrap();

    assert!(
        engine.active_incidents().is_empty(),
        "the incident is cleared once the append succeeds",
    );
    // The tool's output is now appended to the corrected array.
    assert_eq!(
        container_output_collection(&engine, inst, container, "results"),
        Some(Value::List(vec![Value::Str("x".to_string())])),
        "resolving the incident retries the append against the fixed target",
    );
    // The tool has drained from the active set (it completed on retry).
    let adhoc = engine
        .instance(inst)
        .unwrap()
        .adhoc_instances
        .get(&container)
        .unwrap();
    assert!(
        !adhoc.active.contains(&tool.element_instance_key),
        "the tool drains once its deferred completion is re-driven",
    );
}

#[test]
fn errored_correlation_key_raises_incident_and_reopens_on_resolve() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process_with_concat_correlation_key()))
        .unwrap();
    // `task` is absent at open time, so `task.id` is null and the concat errors.
    let created = engine
        .apply_command(Command::create_instance_with(
            "concat-corr",
            vars(&[("planKey", Value::Str("plan#1".into()))]),
        ))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // No unmatchable subscription is opened; instead an incident is raised.
    assert!(
        engine.message_subscriptions().is_empty(),
        "an unevaluable correlation key must not open a subscription"
    );
    let incident_key = created
        .iter()
        .find_map(|e| match e {
            Event::IncidentRaised {
                incident_key, kind, ..
            } if *kind == state::IncidentKind::ExtractValueError => Some(*incident_key),
            _ => None,
        })
        // Zeebe `evaluateMessageCorrelationKeyExpression` fails EXTRACT_VALUE_ERROR.
        .expect("an ExtractValueError incident is raised");
    assert!(
        !engine.is_completed(instance_key),
        "the token must still be parked"
    );
    assert_eq!(engine.instance(instance_key).unwrap().incidents.len(), 1);

    // Correct the variable so the key can evaluate, then resolve the incident.
    let mut task_map = std::collections::BTreeMap::new();
    task_map.insert("id".to_string(), Value::Str("w1".into()));
    engine
        .apply_command(Command::set_variables(
            instance_key,
            vars(&[("task", Value::Map(task_map))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    // Resolving re-opens the subscription with the now-correct key (it does NOT
    // complete the catch and skip the wait).
    assert!(
        !engine.is_completed(instance_key),
        "the catch must keep waiting"
    );
    let subs = engine.message_subscriptions();
    assert_eq!(subs.len(), 1, "the subscription is re-opened on resolve");
    assert_eq!(subs[0].correlation_key, "plan#1:w1");
    assert!(engine.instance(instance_key).unwrap().incidents.is_empty());

    // A matching message now correlates and drives the instance to completion.
    engine
        .apply_command(Command::correlate_message("answered", "plan#1:w1"))
        .unwrap();
    assert!(engine.is_completed(instance_key));
}

/// Issue #1159 (Copilot review round 4): the new `callActivity` spawn arm must
/// only fire for a BOUND callee. An UNBOUND call-activity tool (no
/// `calledElement`) must pass through to completion — the previous generic arm
/// did — instead of spawning with an empty callee and raising a spurious
/// `CalledElementError`. Activating it raises NO incident, completes the tool
/// (its output mapping projects into the container), and re-emits the agent job.
#[test]
fn adhoc_unbound_call_activity_tool_passes_through_without_incident() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_with_unbound_call_activity_tool(),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "parent");

    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job emitted for the ad-hoc container");

    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("Unbound")],
                ..Default::default()
            },
        ))
        .unwrap();

    // The unbound tool spawns NO child process and raises NO incident — it passes
    // straight through to completion.
    assert!(
        engine
            .activate_jobs("probe-child", "W", 10, 1_000, 0)
            .is_empty(),
        "an unbound call-activity tool spawns no child process"
    );
    assert!(
        engine.instance(inst).unwrap().incidents.is_empty(),
        "an unbound call-activity tool passes through — no spurious CalledElementError"
    );

    // It completed like a pass-through tool: its output mapping projected `42`
    // into the container scope, visible to the next agent turn. (`outputElement`
    // reads the child scope, where the tool output target is not set, so the
    // collected entry is null — the projection lands in the container, not the
    // child.)
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job re-emitted after the unbound tool drained");
    assert_eq!(
        agent2.variables.get("toolResult"),
        Some(&Value::Int(42)),
        "the unbound tool completed and projected its pass-through output into \
         the container, got {:?}",
        agent2.variables.get("toolResult")
    );
    engine
        .apply_command(Command::complete_job_with_result(
            agent2.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                completion_condition_fulfilled: true,
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(engine.is_completed(inst), "the parent instance completed");
}

#[test]
fn adhoc_call_activity_tool_spawn_incident_recovers_on_resolve() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(adhoc_agent_tool_calls_undeployed()))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();

    // The callee is not deployed: the spawn parks a recoverable incident and no
    // child job is minted.
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "the unknown callee parks one incident");
    assert_eq!(active[0].kind, state::IncidentKind::CalledElementError);
    match &active[0].redrive {
        Some(state::IoMappingRedrive::AdHocCallActivitySpawn { child_seed }) => {
            // #1176: an ad-hoc call-activity tool preserves its single-pass input
            // projection on the spawn redrive so the respawn reuses it verbatim.
            assert_eq!(
                child_seed.get("customerRequest"),
                Some(&Value::Str("a mortgage".into())),
                "the spawn incident carries the tool's preserved input projection",
            );
        }
        other => panic!("expected AdHocCallActivitySpawn redrive, got {other:?}"),
    }
    assert!(
        engine
            .activate_jobs("probe-child", "W", 10, 1_000, 0)
            .is_empty(),
        "no child is instantiated while the callee is missing"
    );

    // Deploy the callee and resolve: resolution re-attempts the spawn.
    engine
        .apply_command(Command::DeployProcess(specialist_proc()))
        .unwrap();
    let incident_key = engine.incidents()[0].key;
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    assert!(
        engine.active_incidents().is_empty(),
        "resolving the incident cleared it by spawning the child"
    );
    let child_jobs = engine.activate_jobs("probe-child", "W", 10, 1_000, 0);
    assert_eq!(
        child_jobs.len(),
        1,
        "resolving the spawn incident re-attempted the spawn and instantiated the \
         callee — it did not silently complete the tool"
    );
    assert_eq!(
        child_jobs[0].variables.get("customerRequest"),
        Some(&Value::Str("a mortgage".into())),
        "the retried spawn re-applied the tool's input mapping"
    );
    assert!(!engine.is_completed(inst), "the parent waits for the child");
}

/// Zeebe parity for the #1176 spawn-incident redrive under
/// `propagateAllParentVariables="true"`: when the incident resolves, Zeebe's
/// `CallActivityProcessor.finalizeActivation` re-reads the call activity's
/// CURRENT scope via `copyAllVariablesToProcessInstance`, so a container variable
/// that became visible *after* the incident (here an operator `SetVariables`
/// write, but equally another tool propagating its output) must cross into the
/// child on redrive. The redrive must NOT freeze the first-pass view — it overlays
/// only the preserved single-pass input projection onto a fresh all-parent view.
#[test]
fn adhoc_call_activity_tool_propagate_all_redrive_sees_post_incident_container_var() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            adhoc_agent_tool_calls_undeployed_propagate_all(),
        ))
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance_with(
            "parent",
            vars(&[("askedAbout", Value::Str("a mortgage".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent job");
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("CallSpecialist")],
                ..Default::default()
            },
        ))
        .unwrap();

    // First spawn parks a recoverable incident: the callee is undeployed.
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "the unknown callee parks one incident");
    assert_eq!(active[0].kind, state::IncidentKind::CalledElementError);

    // A container variable becomes visible only AFTER the incident is parked —
    // e.g. an operator sets the variable that unblocks the redrive, or another
    // ad-hoc tool propagates its output into the container.
    engine
        .apply_command(Command::SetVariables {
            scope_key: inst,
            variables: vars(&[("lateVar", Value::Str("added after incident".into()))]),
            local: false,
        })
        .unwrap();

    // Deploy the callee and resolve: the redrive re-attempts the spawn.
    engine
        .apply_command(Command::DeployProcess(specialist_proc()))
        .unwrap();
    let incident_key = engine.incidents()[0].key;
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(
        engine.active_incidents().is_empty(),
        "resolving the incident cleared it by spawning the child"
    );

    let child = engine
        .activate_jobs("probe-child", "W", 10, 1_000, 0)
        .into_iter()
        .next()
        .expect("child spawned on redrive")
        .variables
        .as_ref()
        .clone();

    // The preserved single-pass input projection still crosses (child-local wins).
    assert_eq!(
        child.get("customerRequest"),
        Some(&Value::Str("a mortgage".into())),
        "the redrive re-applied the preserved input projection",
    );
    // propagateAllParentVariables=true → the original parent variable crosses.
    assert_eq!(
        child.get("askedAbout"),
        Some(&Value::Str("a mortgage".into())),
        "propagateAllParentVariables=true crosses the original parent variable",
    );
    // The crux (#1176 propagate=true gap): the variable that became visible AFTER
    // the incident must ALSO cross, because the redrive seeds from a fresh
    // all-parent view — not a frozen first-pass snapshot. Before the fix this was
    // absent (the seed was the frozen first-pass child_vars).
    assert_eq!(
        child.get("lateVar"),
        Some(&Value::Str("added after incident".into())),
        "propagateAllParentVariables=true redrive must see the container variable \
         that became visible after the incident (Zeebe re-reads current scope; the \
         seed is not frozen at first-pass time)",
    );
    assert!(!engine.is_completed(inst), "the parent waits for the child");
}

#[test]
fn adhoc_call_activity_tool_preserves_chained_output_projection_across_type_incident() {
    // Clean completion projects the chain single-pass: `intermediate = <status>`,
    // and `toolCallResult = <intermediate>` reads the child's ORIGINAL variables
    // (no `intermediate`), so it is null.
    let (clean_intermediate, clean_result) = chained_output_container_projection(false);
    assert_eq!(
        clean_intermediate,
        Some(Value::Str("ok".into())),
        "clean completion: intermediate = <status>",
    );
    assert_eq!(
        clean_result,
        Some(Value::Null),
        "clean completion: toolCallResult reads the original child view, so it is \
         exactly null (asserted explicitly so a stray non-null value can't become \
         a non-diagnostic baseline for the redrive comparison below)",
    );

    // The redrive after the output-collection type incident must reproduce the
    // SAME projection — not re-evaluate the chained output mappings against the
    // seeded child scope (which now carries `intermediate`, making
    // `toolCallResult = <intermediate>` = "ok"). This is the #1176 output-side
    // defect.
    let (retry_intermediate, retry_result) = chained_output_container_projection(true);
    assert_eq!(
        retry_result, clean_result,
        "the redrive's toolCallResult must match the clean completion \
         (single-pass output projection preserved, not re-evaluated against the \
         mutated child scope)",
    );
    assert_eq!(
        retry_intermediate, clean_intermediate,
        "the redrive's intermediate must match the clean completion",
    );
}

#[test]
fn subprocess_input_mapping_failure_reenters_the_body_on_resolve() {
    // A sub-process whose INPUT `zeebe:ioMapping` fails parks ACTIVATED on an
    // `IoMapping` incident with NO inner token yet. Fixing the variable and
    // resolving must re-run the activation (#946 `RetryActivation`): re-apply the
    // inputs and ENTER the body (start event → inner job). It must never be
    // mistaken for a drained sub-process and completed straight past its body —
    // that silently skips the sub-process's work (a guard incident an operator
    // repaired would then advance the flow as if the node had run).
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(subprocess_with_input_mapping(
            Vec::new(),
        )))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "sub-scope",
            vars(&[("seed", Value::Str("oops".into()))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert_eq!(engine.state().jobs.len(), 0, "no inner job while parked");
    // Parked, not skipped: the instance has not run past the sub-process.
    assert!(
        !engine.is_completed(key),
        "a sub-process parked on an input-mapping incident must not complete"
    );
    let incident_key = engine.incidents()[0].key;

    engine
        .apply_command(Command::set_variables(
            key,
            BTreeMap::from([("seed".to_string(), Value::Int(4))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    assert!(engine.instance(key).unwrap().incidents.is_empty());
    assert!(
        !engine.is_completed(key),
        "the sub-process must not complete past its body on resolve"
    );
    let jobs = engine.activate_jobs("work", "w", 1, 60_000, 0);
    assert_eq!(
        jobs.len(),
        1,
        "resolving re-entered the body: the inner job exists"
    );
    assert_eq!(jobs[0].variables.get("scoped"), Some(&Value::Int(5)));
}

// ---------------------------------------------------------------------------
// #1390 — job-type FEEL expression failures raise EXTRACT_VALUE_ERROR
// (Zeebe `JobWorkerElementIncidentTest` parity).
// ---------------------------------------------------------------------------

/// A linear process whose single service task's job type is the given raw
/// `zeebe:taskDefinition type` text (a literal or a `=…` FEEL expression).
fn task_with_job_type_expr(job_type: &str) -> ProcessDefinition {
    ProcessBuilder::new("job-type-incident")
        .start_event("start")
        .service_task("task", job_type)
        .end_event("end")
        .connect("start", "task")
        .connect("task", "end")
        .build()
        .unwrap()
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn should_create_incident_if_job_type_expression_evaluation_failed() {
    // Zeebe `JobWorkerElementIncidentTest.shouldCreateIncidentIfJobTypeExpressionEvaluationFailed`:
    // a job-type FEEL expression that does not yield a string (a missing
    // variable without `is defined`, or — here — a type error such as
    // concatenating a string with a number, which feel-scala suppresses to
    // `null`, #1392) raises an EXTRACT_VALUE_ERROR incident on the task
    // and creates NO job. nano used to fall back to the literal expression text
    // as the job type, parking the token with no incident and no subscribable
    // worker (#1390).
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(task_with_job_type_expr(
            r#"= "senior:feature" + (if is defined(model) and model != null then "@" + model else "")"#,
        )))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            vars(&[("model", Value::Int(42))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "exactly one incident raised");
    assert_eq!(
        active[0].kind,
        state::IncidentKind::ExtractValueError,
        "a failed job-type expression maps to the EXTRACT_VALUE_ERROR taxonomy",
    );
    assert_eq!(active[0].element_id, "task");
    assert!(
        active[0].reason.contains("to be 'STRING', but was 'NULL'"),
        "the reason names the failed expression and its null result: {}",
        active[0].reason
    );
    assert_eq!(
        engine.state().jobs.len(),
        0,
        "no job is created — in particular none typed with the raw expression text",
    );
    assert!(!engine.is_completed(key), "the token parks on the incident");
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn should_create_incident_if_job_type_expression_of_invalid_type() {
    // Zeebe `…shouldCreateIncidentIfJobTypeExpressionOfInvalidType`: a job-type
    // expression that evaluates to a non-string (a context/map here) raises
    // EXTRACT_VALUE_ERROR and creates no job.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(task_with_job_type_expr("= {a: 1}")))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            BTreeMap::new(),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kind, state::IncidentKind::ExtractValueError);
    assert_eq!(active[0].element_id, "task");
    assert_eq!(engine.state().jobs.len(), 0);
    assert!(!engine.is_completed(key));
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn should_create_incident_if_job_type_expression_is_empty_string() {
    // Zeebe `…shouldCreateIncidentIfJobTypeExpressionIsEmptyString`: a job-type
    // expression that evaluates to the empty string raises EXTRACT_VALUE_ERROR
    // and creates no job.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(task_with_job_type_expr(r#"= """#)))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            BTreeMap::new(),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kind, state::IncidentKind::ExtractValueError);
    assert!(
        active[0].reason.contains("empty string"),
        "the reason calls out the empty result: {}",
        active[0].reason
    );
    assert_eq!(engine.state().jobs.len(), 0);
    assert!(!engine.is_completed(key));
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn should_create_incident_if_job_type_expression_of_non_string_scalar_type() {
    // Zeebe `…shouldCreateIncidentIfJobTypeExpressionOfInvalidType` covers the
    // whole non-string class: a job type must BE a string, not merely be
    // renderable as one. Numbers, booleans, lists and temporal values all raise
    // EXTRACT_VALUE_ERROR and create no job — nano's `eval_string` used to
    // coerce them to their FEEL text (`=42` created a job typed `"42"`).
    for expr in [
        "=42",
        "=1.5",
        "=true",
        "=[1, 2]",
        r#"=@"2024-01-01""#,
        r#"=@"P1D""#,
    ] {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(task_with_job_type_expr(expr)))
            .unwrap();
        let created = engine
            .apply_command(Command::create_instance_with(
                "job-type-incident",
                BTreeMap::new(),
            ))
            .unwrap();
        let key = created.iter().find_map(|e| e.instance_key()).unwrap();

        let active = engine.active_incidents();
        assert_eq!(
            active.len(),
            1,
            "expression {expr} raises exactly one incident"
        );
        assert_eq!(
            active[0].kind,
            state::IncidentKind::ExtractValueError,
            "expression {expr} maps to the EXTRACT_VALUE_ERROR taxonomy"
        );
        assert_eq!(active[0].element_id, "task");
        assert!(
            active[0].reason.contains("to be 'STRING'"),
            "the reason calls out the non-string result for {expr}: {}",
            active[0].reason
        );
        assert_eq!(
            engine.state().jobs.len(),
            0,
            "expression {expr} creates no job"
        );
        assert!(
            !engine.is_completed(key),
            "expression {expr} parks the token"
        );
    }
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn should_create_incident_if_job_type_expression_exceeds_max_length() {
    // Zeebe `BpmnJobBehavior.evalTypeExp` (maxWorkerTypeLength, default 32 * 1024): a
    // job-type expression whose result is longer than the cap raises
    // EXTRACT_VALUE_ERROR and creates no job.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(task_with_job_type_expr("=jobType")))
        .unwrap();
    let long = "x".repeat(MAX_JOB_TYPE_LENGTH + 1);
    let created = engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            vars(&[("jobType", Value::Str(long))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kind, state::IncidentKind::ExtractValueError);
    assert!(
        active[0].reason.contains("maximum length of"),
        "the reason calls out the length cap: {}",
        active[0].reason
    );
    assert_eq!(engine.state().jobs.len(), 0);
    assert!(!engine.is_completed(key));
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn should_resolve_incident_after_job_type_expression_evaluation_failed() {
    // Zeebe `…shouldResolveIncidentAfterJobTypeExpressionEvaluationFailed`: the
    // incident is recoverable — after updating the variables the expression
    // reads, resolving it retries the activation and the job is created with
    // the now-resolved type.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(task_with_job_type_expr(
            r#"= "senior:feature" + (if is defined(model) and model != null then "@" + model else "")"#,
        )))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            vars(&[("model", Value::Int(42))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let incident_key = engine.incidents()[0].key;

    // Fix the variable so the expression evaluates, then resolve: activation is
    // retried and the job appears under the resolved type.
    engine
        .apply_command(Command::set_variables(
            key,
            BTreeMap::from([("model".to_string(), Value::Str("kimi-k3".into()))]),
        ))
        .unwrap();
    let resolve_events = engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let _ = &resolve_events;
    assert!(
        engine.active_incidents().is_empty(),
        "the incident is resolved",
    );
    let jobs = engine.activate_jobs("senior:feature@kimi-k3", "w", 1, 60_000, 0);
    assert_eq!(
        jobs.len(),
        1,
        "resolving retried the activation: the job exists under the resolved type",
    );
    assert_eq!(jobs[0].element_id, "task");
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn should_re_raise_incident_if_job_type_expression_still_fails_after_resolve() {
    // Resolving WITHOUT fixing the variables retries the activation, which
    // fails again and raises a fresh incident (Zeebe: the retried evaluation
    // produces a new incident, it does not silently swallow the failure).
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(task_with_job_type_expr(
            "=jobType + suffix",
        )))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            vars(&[("jobType", Value::Str("work".into()))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let incident_key = engine.incidents()[0].key;

    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(
        active.len(),
        1,
        "the retried activation fails again: a fresh incident is raised",
    );
    assert_eq!(active[0].kind, state::IncidentKind::ExtractValueError);
    assert_ne!(
        active[0].key, incident_key,
        "the re-raised incident is a new record",
    );
    assert_eq!(engine.state().jobs.len(), 0);
    assert!(!engine.is_completed(key));
}

#[test]
fn job_type_expression_resolves_against_updated_variables() {
    // The happy path from the #1390 repro: a valid model variable yields the
    // concatenated type, and an absent/null model yields the bare type — both
    // without an incident.
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(task_with_job_type_expr(
            r#"= "senior:feature" + (if is defined(model) and model != null then "@" + model else "")"#,
        )))
        .unwrap();

    let created = engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            vars(&[("model", Value::Str("kimi-k3".into()))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    assert!(engine.active_incidents().is_empty());
    assert_eq!(
        engine
            .activate_jobs("senior:feature@kimi-k3", "w", 1, 60_000, 0)
            .len(),
        1
    );
    engine.apply_command(Command::cancel_instance(key)).unwrap();

    // Absent `model` → the bare type.
    engine
        .apply_command(Command::create_instance_with(
            "job-type-incident",
            BTreeMap::new(),
        ))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    assert_eq!(
        engine
            .activate_jobs("senior:feature", "w", 1, 60_000, 0)
            .len(),
        1
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_tool_job_type_failure_parks_container_before_any_child_creation() {
    // #1390 review: a tool whose job-type expression fails must be validated
    // BEFORE any child-creation side effect. The incident parks on the
    // CONTAINER with no inner instance, no tool child and no job; resolving it
    // re-activates the tool with its original seed (`AdHocToolJobType`), a
    // clean retry — never a resolve that clears the incident without
    // recreating the job.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;

    // The agent activates toolA while `toolType` is unbound: the job-type
    // expression fails BEFORE the tool child exists.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "exactly one incident raised");
    assert_eq!(active[0].kind, state::IncidentKind::ExtractValueError);
    assert_eq!(
        active[0].element_instance_key, container,
        "the incident parks on the CONTAINER — the tool child was never created",
    );
    assert_eq!(active[0].element_id, "agent");
    assert!(
        matches!(
            active[0].redrive,
            Some(state::IoMappingRedrive::AdHocToolJobType { .. })
        ),
        "the redrive re-activates the tool with its preserved seed: {:?}",
        active[0].redrive
    );
    assert_eq!(
        engine.state().jobs.len(),
        1,
        "only the (already-completed) agent job exists — no tool job was minted",
    );
    assert!(
        !engine.is_completed(inst),
        "the container parks on the incident"
    );
    let incident_key = active[0].key;

    // Fix the variable and resolve: the tool is re-activated cleanly and its
    // job appears under the resolved type.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("toolType".to_string(), Value::Str("tool".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    let tool_jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(
        tool_jobs.len(),
        1,
        "resolving re-activated the tool: its job exists under the resolved type",
    );
    assert_eq!(tool_jobs[0].element_id, "toolA");
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_tool_job_type_re_raise_after_resolve_keeps_container_parked() {
    // Resolving WITHOUT fixing the variable re-activates the tool, which fails
    // again at the same pre-creation gate: a fresh incident on the container,
    // still no child and no job (Zeebe: the retried evaluation produces a new
    // incident rather than silently swallowing the failure).
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container = agent.element_instance_key;
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    let incident_key = engine.incidents()[0].key;

    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(
        active.len(),
        1,
        "the retried tool activation fails again: a fresh incident is raised",
    );
    assert_eq!(active[0].kind, state::IncidentKind::ExtractValueError);
    assert_ne!(active[0].key, incident_key, "a new incident record");
    assert_eq!(active[0].element_instance_key, container);
    assert_eq!(
        engine.state().jobs.len(),
        1,
        "only the (already-completed) agent job exists — the retry minted no job",
    );
    assert!(!engine.is_completed(inst));
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_tool_job_type_redrive_reapplies_input_mappings_to_original_seed() {
    // #1390 review: the `AdHocToolJobType` redrive must carry the seed captured
    // BEFORE the tool's input mappings ran; otherwise a self-referential
    // mapping (`counter := counter + 1`) double-applies on resolve.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
                <zeebe:ioMapping>
                  <zeebe:input source="=counter + 1" target="counter" />
                </zeebe:ioMapping>
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "p",
            BTreeMap::from([("counter".to_string(), Value::Int(1))]),
        ))
        .unwrap();
    let inst = engine.state().instances.keys().copied().next().unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    let incident_key = engine.active_incidents()[0].key;
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("toolType".to_string(), Value::Str("tool".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        jobs[0].variables.get("counter"),
        Some(&Value::Int(2)),
        "input mapping applied once to the original seed, not to its own output",
    );
}

#[test]
fn nested_declarative_adhoc_with_long_id_is_not_job_type_validated() {
    // #1390 review: a nested DECLARATIVE (BPMN_TASK) container creates no
    // agent job, so its element-id fallback "job type" must not be validated —
    // a valid 129-char id must activate its collection, not raise an incident.
    let long_id = format!("n{}", "x".repeat(128));
    let xml = format!(
        r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
            </bpmn:extensionElements>
            <bpmn:adHocSubProcess id="{long_id}">
              <bpmn:extensionElements>
                <zeebe:adHoc activeElementsCollection="=[&quot;inner&quot;]" />
              </bpmn:extensionElements>
              <bpmn:serviceTask id="inner">
                <bpmn:extensionElements>
                  <zeebe:taskDefinition type="inner-work" />
                </bpmn:extensionElements>
              </bpmn:serviceTask>
            </bpmn:adHocSubProcess>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#
    );
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(&xml).unwrap().remove(0),
        ))
        .unwrap();
    create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element(&long_id)],
                ..Default::default()
            },
        ))
        .unwrap();
    assert!(
        engine.active_incidents().is_empty(),
        "{:?}",
        engine.active_incidents()
    );
    assert_eq!(
        engine.activate_jobs("inner-work", "W", 10, 1_000, 0).len(),
        1,
        "the nested declarative container activated its collection",
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_tool_job_type_redrive_applies_scope_corrections_over_the_frozen_seed() {
    // #1390 review: when the invalid type came from the ACTIVATION SEED (the
    // agent passed `toolType = 42` in the activate-element variables), the
    // frozen redrive seed shadows the operator's `SetVariables` correction on
    // the container scope — the seed was captured before any scope write could
    // exist. The redrive must overlay the incident scope's (later) writes onto
    // the seed so the correction wins; otherwise the retry re-applies `42`
    // forever and the incident can never be cleared.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();

    // The agent activates toolA with a seed whose `toolType` is a NUMBER: the
    // job-type expression fails on the seed value itself.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "toolA",
                    &[("toolType", Value::Int(42))],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "the seed's non-string type fails");
    assert_eq!(active[0].kind, state::IncidentKind::ExtractValueError);
    let incident_key = active[0].key;

    // The operator corrects `toolType` on the container scope and resolves:
    // the retry must see the correction, not the frozen seed's `42`.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("toolType".to_string(), Value::Str("tool".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    assert!(
        engine.active_incidents().is_empty(),
        "the corrected scope variable wins over the frozen seed: {:?}",
        engine.active_incidents()
    );
    let jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(
        jobs.len(),
        1,
        "the retried tool minted its job under the corrected type",
    );
    assert_eq!(jobs[0].element_id, "toolA");
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_tool_job_type_incident_blocks_agent_job_reemit_until_resolved() {
    // #1390 review: a tool whose activation failed before its child was created
    // never entered the container's active set, so completing the turn's OTHER
    // tool drains the set and would re-emit the agent job — letting the agent
    // complete the container out from under the parked retry. The container
    // must park (no new agent job) while the incident is unresolved.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="toolB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="work-b" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();

    // The agent activates toolA (whose type expression fails) and toolB (fine)
    // in one turn.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA"), activate_element("toolB")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1);
    let incident_key = engine.active_incidents()[0].key;

    // Completing toolB drains the active set — but the container must NOT
    // re-emit its agent job while toolA's incident is unresolved.
    let tool_b = engine
        .activate_jobs("work-b", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolB")
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            tool_b.key,
            BTreeMap::from([("result".to_string(), Value::Int(1))]),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert!(
        engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .is_empty(),
        "no new agent turn while the failed tool's incident is unresolved",
    );
    assert!(!engine.state().instances.is_empty());

    // Resolve (with the type fixed): the failed tool re-activates, and once it
    // drains the agent job is re-emitted for the next turn.
    engine
        .apply_command(Command::set_variables(
            engine.state().instances.keys().copied().next().unwrap(),
            BTreeMap::from([("toolType".to_string(), Value::Str("work-a".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let tool_a = engine
        .activate_jobs("work-a", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .expect("resolving re-activated toolA");
    engine
        .apply_command(Command::complete_job_with_result(
            tool_a.key,
            BTreeMap::from([("result".to_string(), Value::Int(2))]),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert_eq!(
        engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .len(),
        1,
        "once the incident is resolved and the retried tool drains, the next agent turn is emitted",
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn declarative_adhoc_tool_job_type_incident_blocks_container_completion_until_resolved() {
    // #1390 review: in a DECLARATIVE (BPMN_TASK) container, a tool whose
    // activation failed before its child was created is not in the active set,
    // so the collection draining would complete the container and destroy the
    // state the incident's redrive needs. Completion must park until the
    // incident is resolved.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:adHoc activeElementsCollection="=[&quot;toolA&quot;, &quot;toolB&quot;]" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="toolB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="work-b" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");

    // toolA's type expression fails on activation; toolB activates fine.
    assert_eq!(engine.active_incidents().len(), 1);
    let incident_key = engine.active_incidents()[0].key;
    let tool_b = engine
        .activate_jobs("work-b", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolB")
        .unwrap();

    // Draining the collection (toolB completes) must NOT complete the
    // container while toolA's incident is unresolved.
    engine
        .apply_command(Command::complete_job_with_result(
            tool_b.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert!(
        !engine.is_completed(inst),
        "the declarative container parks on the failed tool's incident",
    );

    // Fix the type and resolve: toolA re-activates, and completing it lets the
    // container (and the instance) complete.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("toolType".to_string(), Value::Str("work-a".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let tool_a = engine
        .activate_jobs("work-a", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .expect("resolving re-activated toolA");
    engine
        .apply_command(Command::complete_job_with_result(
            tool_a.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "once the retried tool drains, the declarative container completes",
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_tool_job_type_redrive_resolves_against_current_scope_view() {
    // #1390 review: the redrive must resolve the tool against the container's
    // CURRENT scope view, not the frozen activation seed — otherwise a seed
    // value that IS the failure (`toolType = 42`) can never be corrected. The
    // scope chain's current binding of a name wins over the seed, so the
    // operator's `SetVariables` corrections (here `toolType`, and a `counter`
    // the root re-set while the incident parked) are what the retry sees. This
    // mirrors Zeebe, where resolving an incident re-evaluates the element
    // against the current variables.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
                <zeebe:ioMapping>
                  <zeebe:input source="=counter + 1" target="counter" />
                </zeebe:ioMapping>
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    // The root's `counter`, which the agent's seed will shadow at activation.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("counter".to_string(), Value::Int(1))]),
        ))
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();

    // The agent seeds `counter = 10` (shadowing the root) and a `toolType`
    // whose non-string value fails the pre-creation gate.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element_with(
                    "toolA",
                    &[("toolType", Value::Int(42)), ("counter", Value::Int(10))],
                )],
                ..Default::default()
            },
        ))
        .unwrap();
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "the seed's non-string type fails");
    let incident_key = active[0].key;

    // The operator corrects the failing `toolType` (and, while the incident is
    // parked, the root's `counter` is the current value the retry resolves
    // against — the frozen seed's shadow does not survive the incident).
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("toolType".to_string(), Value::Str("tool".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();

    assert!(
        engine.active_incidents().is_empty(),
        "{:?}",
        engine.active_incidents()
    );
    let jobs = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        jobs[0].variables.get("counter"),
        Some(&Value::Int(2)),
        "the retry resolves against the current scope view: the root's counter (1) + 1",
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_cancel_remaining_resolves_container_tool_type_incident() {
    // #1390 review: an agent's `cancelRemainingInstances=true` completion tears
    // the container down, but a pre-creation tool-type failure's incident sits
    // on the CONTAINER itself (not on any created child), so the child sweep
    // misses it. The teardown must resolve it: an active incident must not
    // outlive the container whose retry state it targets. A PARALLEL sibling
    // token keeps the instance alive after the container completes, so the
    // leak is observable (a whole-instance terminate would close the incident
    // on its own).
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:parallelGateway id="fork" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:serviceTask id="sibling">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="sibling-work" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e1" />
          <bpmn:endEvent id="e2" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="fork" />
          <bpmn:sequenceFlow id="f2" sourceRef="fork" targetRef="agent" />
          <bpmn:sequenceFlow id="f3" sourceRef="fork" targetRef="sibling" />
          <bpmn:sequenceFlow id="f4" sourceRef="agent" targetRef="e1" />
          <bpmn:sequenceFlow id="f5" sourceRef="sibling" targetRef="e2" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    let container_key = agent.element_instance_key;

    // Turn 1: the agent activates toolA, whose type expression fails before its
    // child is created — the incident parks on the CONTAINER.
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(
        engine.active_incidents().len(),
        1,
        "the pre-creation failure parked an incident on the container",
    );

    // Turn 2: with the incident live, the operator cancels the container via
    // the external activate-activities command (`cancelRemainingInstances`).
    // The teardown must resolve the container's own incident — not leave it
    // active against the removed container's retry state.
    engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: container_key,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .unwrap();

    // The container is gone, but the instance lives on (the sibling token is
    // still open), so the incident must have been resolved by the teardown.
    assert!(
        !engine.is_completed(inst),
        "the sibling token keeps the instance alive",
    );
    assert!(
        engine.active_incidents().is_empty(),
        "the cancel teardown resolved the container's own incident: {:?}",
        engine.active_incidents()
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_completion_condition_latches_while_tool_incident_parks_completion() {
    // #1390 review: with `cancelRemainingInstances=false`, a fulfilled
    // completion condition must LATCH when the last created sibling drains
    // while another tool is parked on a pre-creation incident. Otherwise the
    // fulfilment is lost: the incident guard drops the completion request, and
    // if the recovered tool's output makes the condition false again, the
    // container re-emits the agent job instead of completing.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent" cancelRemainingInstances="false">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:completionCondition>=done</bpmn:completionCondition>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="toolB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="work-b" />
                <zeebe:ioMapping>
                  <zeebe:output source="=done" target="done" />
                </zeebe:ioMapping>
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();

    // The agent activates toolA (type expression fails) and toolB (fine).
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA"), activate_element("toolB")],
                ..Default::default()
            },
        ))
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1);
    let incident_key = engine.active_incidents()[0].key;

    // toolB completes setting `done = true`: the condition is fulfilled, but
    // toolA's incident parks the completion. The fulfilment must LATCH now.
    let tool_b = engine
        .activate_jobs("work-b", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolB")
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            tool_b.key,
            BTreeMap::from([("done".to_string(), Value::Bool(true))]),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert!(
        !engine.is_completed(inst),
        "the incident parks the container completion",
    );
    assert!(
        engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .is_empty(),
        "no new agent turn while the incident parks",
    );

    // The operator fixes the type and resolves. toolA re-activates and
    // completes WITHOUT setting `done` — the container scope keeps `done =
    // true`, so this cannot distinguish a latch from a re-evaluation by
    // itself; what must NOT happen is a new agent turn (the lost-latch
    // symptom: the guard dropped the request, the condition re-evaluates
    // against the post-recovery scope, and the container continues instead of
    // completing). Flip `done` false via the recovered tool's output to force
    // the distinction: the latched fulfilment still completes the container.
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("toolType".to_string(), Value::Str("work-a".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let tool_a = engine
        .activate_jobs("work-a", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "toolA")
        .expect("resolving re-activated toolA");
    engine
        .apply_command(Command::complete_job_with_result(
            tool_a.key,
            BTreeMap::from([("done".to_string(), Value::Bool(false))]),
            crate::model::AdHocJobResult::default(),
        ))
        .unwrap();
    assert!(
        engine.is_completed(inst),
        "the latched fulfilment completes the container even though the \
         recovered tool's output flipped the condition false",
    );
}

// zeebe-cells: incident:JOB_NO_RETRIES
#[test]
fn adhoc_cancel_remaining_cancels_failed_agent_job_before_resolving_incident() {
    // #1390 review: an external cancel-remaining on a container whose own agent
    // job failed (retries exhausted, `JobNoRetries` parked on the container)
    // must cancel that job before resolving the incident. Resolving alone would
    // resurrect the failed job to `Created` while the container is removed,
    // leaving an orphaned, activatable agent job. A parallel sibling keeps the
    // instance alive so the orphan is observable.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:parallelGateway id="fork" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:serviceTask id="sibling">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="sibling-work" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e1" />
          <bpmn:endEvent id="e2" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="fork" />
          <bpmn:sequenceFlow id="f2" sourceRef="fork" targetRef="agent" />
          <bpmn:sequenceFlow id="f3" sourceRef="fork" targetRef="sibling" />
          <bpmn:sequenceFlow id="f4" sourceRef="agent" targetRef="e1" />
          <bpmn:sequenceFlow id="f5" sourceRef="sibling" targetRef="e2" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    engine
        .apply_command(Command::fail_job(agent.key, 0, "boom"))
        .unwrap();
    assert_eq!(engine.active_incidents().len(), 1, "JobNoRetries parked");

    engine
        .apply_command(Command::ActivateAdHocActivities {
            ad_hoc_instance_key: agent.element_instance_key,
            activate_elements: Vec::new(),
            cancel_remaining: true,
        })
        .unwrap();

    assert!(!engine.is_completed(inst), "the sibling keeps it alive");
    assert!(
        engine.active_incidents().is_empty(),
        "{:?}",
        engine.active_incidents()
    );
    assert!(
        engine
            .activate_jobs("agent-worker", "W", 10, 1_000, 0)
            .is_empty(),
        "the failed agent job must be cancelled, not resurrected as an orphan",
    );
}

// zeebe-cells: incident:EXTRACT_VALUE_ERROR
#[test]
fn adhoc_tool_redrive_keeps_unseeded_names_inherited() {
    // #1390 review: the redrive must not copy inherited names the seed does
    // not carry into the recovered tool's local scope. With root `result = 0`
    // and an empty seed, completing the recovered tool with `result = 1`
    // updates the enclosing scope; a stale local copy would make
    // `outputElement="=result"` read `0`.
    let xml = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="=toolType" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(
            crate::bpmn::parse_bpmn(xml).unwrap().remove(0),
        ))
        .unwrap();
    let inst = create_instance_key(&mut engine, "p");
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([
                ("result".to_string(), Value::Int(0)),
                ("toolType".to_string(), Value::Int(42)),
            ]),
        ))
        .unwrap();
    let agent = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .unwrap();
    engine
        .apply_command(Command::complete_job_with_result(
            agent.key,
            BTreeMap::new(),
            crate::model::AdHocJobResult {
                activate_elements: vec![activate_element("toolA")],
                ..Default::default()
            },
        ))
        .unwrap();
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    let incident_key = active[0].key;
    engine
        .apply_command(Command::set_variables(
            inst,
            BTreeMap::from([("toolType".to_string(), Value::Str("tool".into()))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    let tool = engine.activate_jobs("tool", "W", 10, 1_000, 0);
    assert_eq!(tool.len(), 1);
    engine
        .apply_command(Command::complete_job_with(
            tool[0].key,
            BTreeMap::from([("result".to_string(), Value::Int(1))]),
        ))
        .unwrap();
    let agent2 = engine
        .activate_jobs("agent-worker", "W", 10, 1_000, 0)
        .into_iter()
        .find(|j| j.element_id == "agent")
        .expect("agent re-emitted after the tool drains");
    assert_eq!(
        agent2.variables.get("results"),
        Some(&Value::List(vec![Value::Int(1)])),
        "outputElement reads the tool's fresh result, not a stale local copy",
    );
}

// #1384: a `QuarantineOffheapOrphan` command raises a durable
// `IncidentKind::VariablesLost` incident on the instance root — the storage
// layer's off-heap-orphan quarantine routed through the engine so the loss is
// journaled and replicated, not just logged. The command is idempotent (a
// leader retry / replay does not double-raise) and a no-op for an unknown or
// terminal instance.
#[test]
fn quarantine_offheap_orphan_raises_a_durable_variables_lost_incident() {
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("orphan"))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let events = engine
        .apply_command(Command::QuarantineOffheapOrphan {
            instance_key: key,
            stamp: None,
        })
        .unwrap();
    // Exactly one IncidentRaised, pinned to the instance root.
    let raised: Vec<&Event> = events
        .iter()
        .filter(|e| matches!(e, Event::IncidentRaised { .. }))
        .collect();
    assert_eq!(raised.len(), 1, "one IncidentRaised per quarantine");
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    let incident = active[0];
    assert_eq!(incident.kind, state::IncidentKind::VariablesLost);
    assert_eq!(incident.instance_key, key);
    assert_eq!(
        incident.element_instance_key, key,
        "parks on the instance root"
    );
    assert_eq!(incident.element_id, "orphan");
    assert_eq!(incident.job_key, None);
    assert_eq!(incident.redrive, None);
    assert!(incident.reason.contains("spill row missing"));

    // Idempotent: a second quarantine of the same instance raises nothing.
    let again = engine
        .apply_command(Command::QuarantineOffheapOrphan {
            instance_key: key,
            stamp: None,
        })
        .unwrap();
    assert!(
        again
            .iter()
            .all(|e| !matches!(e, Event::IncidentRaised { .. })),
        "re-quarantine is a no-op (at-least-once safe)"
    );
    assert_eq!(engine.active_incidents().len(), 1);

    // A no-op for an unknown instance (the orphan may have been cancelled
    // between the quarantine note and the command landing).
    let unknown = engine
        .apply_command(Command::QuarantineOffheapOrphan {
            instance_key: 999_999,
            stamp: None,
        })
        .unwrap();
    assert!(unknown.is_empty(), "unknown instance is a no-op");
}

// #1384 review: a *suspended* instance is a live, resumable state that retains
// all its runtime state — quarantining its lost spill payload must still raise
// the `VariablesLost` incident. Guarding on `Active` alone skipped it, and boot
// reconciliation clears the orphan's spilled flag when it quarantines, so the
// loss could never be detected again once the instance resumed. Terminal states
// (Completed/Terminated) remain a no-op: the orphan may have been cancelled
// between the quarantine note and this command landing.
#[test]
fn quarantine_offheap_orphan_raises_for_a_suspended_instance() {
    let def = ProcessBuilder::new("orphan-suspended")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("orphan-suspended"))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // Suspend the live instance, then quarantine its lost payload.
    engine
        .apply_command(Command::SuspendInstance { instance_key: key })
        .unwrap();
    let events = engine
        .apply_command(Command::QuarantineOffheapOrphan {
            instance_key: key,
            stamp: None,
        })
        .unwrap();
    let raised: Vec<&Event> = events
        .iter()
        .filter(|e| matches!(e, Event::IncidentRaised { .. }))
        .collect();
    assert_eq!(
        raised.len(),
        1,
        "a suspended instance still gets its VariablesLost incident"
    );
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kind, state::IncidentKind::VariablesLost);
    assert_eq!(active[0].instance_key, key);

    // Idempotent across the suspend/quarantine pair too.
    let again = engine
        .apply_command(Command::QuarantineOffheapOrphan {
            instance_key: key,
            stamp: None,
        })
        .unwrap();
    assert!(
        again
            .iter()
            .all(|e| !matches!(e, Event::IncidentRaised { .. })),
        "re-quarantine of a suspended instance is a no-op"
    );
    assert_eq!(engine.active_incidents().len(), 1);
}

// #1384 follower/leader replay parity: the events a leader emits for a
// `QuarantineOffheapOrphan` replay into the IDENTICAL incident on a fresh
// engine (the Raft follower / crash-recovery path), so the durable incident
// diverges nowhere.
#[test]
fn quarantine_offheap_orphan_incident_replays_identically() {
    let def = ProcessBuilder::new("orphan-replay")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut leader = Engine::new();
    let mut journal: Vec<Event> = Vec::new();
    journal.extend(leader.apply_command(Command::DeployProcess(def)).unwrap());
    journal.extend(
        leader
            .apply_command(Command::create_instance("orphan-replay"))
            .unwrap(),
    );
    let key = journal.iter().find_map(|e| e.instance_key()).unwrap();
    journal.extend(
        leader
            .apply_command(Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: None,
            })
            .unwrap(),
    );

    // Replay the exact leader journal into a fresh engine (the follower).
    let follower = Engine::replay(journal);
    let leader_incident = leader.active_incidents();
    let follower_incident = follower.active_incidents();
    assert_eq!(leader_incident.len(), 1);
    assert_eq!(
        leader_incident, follower_incident,
        "the VariablesLost incident reconstructs identically on replay"
    );
    assert_eq!(
        follower_incident[0].kind,
        state::IncidentKind::VariablesLost
    );
}

// #1481: a COLD (wholly off-heap) orphan is absent from engine state by
// construction, so `QuarantineOffheapOrphan` is a no-op for it and the loss
// was never journaled. `QuarantineColdOrphan` records the `VariablesLost`
// incident against the bare instance key, idempotently, and it survives a
// snapshot round-trip and a replay (the durable record after compaction).
#[test]
fn quarantine_cold_orphan_records_a_durable_incident_for_a_non_resident_instance() {
    let mut engine = Engine::new();
    let cold_key: Key = 4_242_424;
    assert!(
        engine
            .apply_command(Command::QuarantineOffheapOrphan {
                instance_key: cold_key,
                stamp: None,
            })
            .unwrap()
            .is_empty(),
        "precondition: the resident-only command records nothing for a cold orphan"
    );

    let events = engine
        .apply_command(Command::QuarantineColdOrphan {
            instance_key: cold_key,
        })
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1
    );
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kind, state::IncidentKind::VariablesLost);
    assert_eq!(active[0].instance_key, cold_key);

    // Idempotent.
    assert!(engine
        .apply_command(Command::QuarantineColdOrphan {
            instance_key: cold_key
        })
        .unwrap()
        .is_empty());
    assert_eq!(engine.active_incidents().len(), 1);

    // Durable: replaying the journal and restoring a snapshot both keep it.
    let replayed = Engine::replay(events);
    assert_eq!(replayed.active_incidents(), engine.active_incidents());
    let restored = Engine::from_snapshot(engine.snapshot());
    assert_eq!(restored.active_incidents(), engine.active_incidents());
}

// #1481: for a RESIDENT instance the cold command defers to the resident path.
#[test]
fn quarantine_cold_orphan_on_a_resident_instance_matches_the_resident_path() {
    let def = ProcessBuilder::new("orphan-cold-res")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("orphan-cold-res"))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    engine
        .apply_command(Command::QuarantineColdOrphan { instance_key: key })
        .unwrap();
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].element_id, "orphan-cold-res");
    assert!(
        engine
            .apply_command(Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: None,
            })
            .unwrap()
            .is_empty(),
        "shares the idempotency guard with the resident command"
    );
}

// #1447: a leader-STAMPED `QuarantineOffheapOrphan` applies identically on a
// replica where the instance is resident and on one where it is cold
// (non-resident) — same events, same incident key, same key counter — because
// it never branches on replica-local residency. The bare (local) form diverges
// on exactly that split, which is the defect the stamp closes.
#[test]
fn stamped_orphan_quarantine_is_residency_independent() {
    use crate::{OrphanIncidentStamp, OrphanKind};
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let boot = || {
        let mut engine = Engine::new();
        engine
            .apply_command_at(Command::DeployProcess(def.clone()), 1)
            .unwrap();
        let created = engine
            .apply_command_at(Command::create_instance("orphan"), 2)
            .unwrap();
        let key = created.iter().find_map(|e| e.instance_key()).unwrap();
        (engine, key)
    };
    let (mut resident, key) = boot();
    let (mut cold, cold_key) = boot();
    assert_eq!(key, cold_key);
    // Replica-local cold tiering: the instance leaves hot state on `cold` only.
    assert!(cold.snapshot_instance(key).is_some(), "cold-shed");
    assert!(cold.instance(key).is_none(), "precondition: cold replica");

    // The leader (resident) resolves the stamp from ITS state. The episode id
    // is the allocator's next key (#1587) — the incident key the proposal will
    // mint — so it is nonzero and deterministic for this fixture.
    let stamp = resident
        .orphan_incident_stamp(key, OrphanKind::Resident)
        .expect("leader stamps a live orphan");
    assert!(stamp.episode > 0, "the leader mints a nonzero episode id");
    assert_eq!(
        stamp,
        OrphanIncidentStamp {
            kind: OrphanKind::Resident,
            element_id: "orphan".into(),
            reason: "variables lost: spill row missing".into(),
            terminal_epoch: 0,
            target_terminated_epoch: 0,
            episode: stamp.episode,
        }
    );
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(stamp),
    };
    let on_resident = resident.apply_command_at(command.clone(), 50).unwrap();
    let on_cold = cold.apply_command_at(command, 50).unwrap();
    assert_eq!(
        on_resident
            .iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1,
        "exactly one incident"
    );
    assert_eq!(
        on_resident, on_cold,
        "identical events on resident and cold replicas"
    );
    assert_eq!(
        resident.snapshot().next_local,
        cold.snapshot().next_local,
        "identical key counters"
    );
    // Once incidented, the leader stamps nothing more (no duplicate proposal).
    assert!(resident
        .orphan_incident_stamp(key, OrphanKind::Resident)
        .is_none());
    // A cold stamp from a leader that does not hold the instance carries the
    // cold metadata.
    let cold_stamp = Engine::new()
        .orphan_incident_stamp(4_242, OrphanKind::Cold)
        .unwrap();
    assert_eq!(cold_stamp.element_id, "");
    assert!(cold_stamp.reason.contains("cold instance row missing"));
}

// #1574: the `VariablesLostQuarantined` event round-trips (replay-compat for
// the persisted event frame).
#[cfg(feature = "serde")]
#[test]
fn variables_lost_quarantined_round_trips() {
    let current = Event::VariablesLostQuarantined {
        instance_key: 7,
        incident_key: 9,
        episode: 9,
    };
    let json = serde_json::to_string(&current).unwrap();
    assert_eq!(serde_json::from_str::<Event>(&json).unwrap(), current);
    // A pre-#1587 frame (no `episode` field) still decodes, defaulting to the
    // episode-blind sentinel 0.
    let legacy = r#"{"VariablesLostQuarantined":{"instance_key":7,"incident_key":9}}"#;
    let decoded = serde_json::from_str::<Event>(legacy).unwrap();
    assert!(matches!(
        decoded,
        Event::VariablesLostQuarantined {
            instance_key: 7,
            incident_key: 9,
            episode: 0,
        }
    ));
}

// #1574: the quarantine's dedup tombstone rides the replicated event log, so it
// replays identically on a fresh engine (crash recovery / follower) and a
// replayed journal does not re-mint the incident.
#[test]
fn quarantine_tombstone_replays_identically() {
    use crate::{OrphanIncidentStamp, OrphanKind};
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut leader = Engine::new();
    let mut journal: Vec<Event> = Vec::new();
    journal.extend(
        leader
            .apply_command_at(Command::DeployProcess(def), 1)
            .unwrap(),
    );
    journal.extend(
        leader
            .apply_command_at(Command::create_instance("orphan"), 2)
            .unwrap(),
    );
    let key = journal.iter().find_map(|e| e.instance_key()).unwrap();
    journal.extend(
        leader
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: key,
                    stamp: Some(OrphanIncidentStamp {
                        kind: OrphanKind::Resident,
                        element_id: "orphan".into(),
                        reason: "variables lost: spill row missing".into(),
                        terminal_epoch: 0,
                        target_terminated_epoch: 0,
                        episode: 0,
                    }),
                },
                50,
            )
            .unwrap(),
    );

    // The leader's journal carries the repair event alongside the incident.
    assert!(
        journal
            .iter()
            .any(|e| matches!(e, Event::VariablesLostQuarantined { .. })),
        "the tombstone is journaled as a replayable event"
    );

    // Replay into a fresh engine: identical tombstone + incident, and a
    // duplicate quarantine after replay is still deduped (no second incident).
    let mut follower = Engine::replay(journal);
    assert!(
        follower.has_active_variables_lost(key),
        "the tombstone survives replay"
    );
    let dup = follower
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(OrphanIncidentStamp {
                    kind: OrphanKind::Resident,
                    element_id: "orphan".into(),
                    reason: "variables lost: spill row missing".into(),
                    terminal_epoch: 0,
                    target_terminated_epoch: 0,
                    episode: 0,
                }),
            },
            51,
        )
        .unwrap();
    assert!(
        dup.iter()
            .all(|e| !matches!(e, Event::IncidentRaised { .. })),
        "a post-replay duplicate mints no second incident"
    );
}

// #1447: the `stamp` field is additive — a pre-#1447 Raft-log command (no
// `stamp`) still decodes (as the local form), and the stamped form round-trips.
#[cfg(feature = "serde")]
#[test]
fn quarantine_offheap_orphan_stamp_is_serde_additive() {
    use crate::{OrphanIncidentStamp, OrphanKind};
    let old: Command =
        serde_json::from_str(r#"{"QuarantineOffheapOrphan":{"instance_key":7}}"#).unwrap();
    assert_eq!(
        old,
        Command::QuarantineOffheapOrphan {
            instance_key: 7,
            stamp: None
        }
    );
    assert_eq!(
        serde_json::to_string(&old).unwrap(),
        r#"{"QuarantineOffheapOrphan":{"instance_key":7}}"#,
        "an unstamped command keeps its pre-#1447 wire shape"
    );
    let stamped = Command::QuarantineOffheapOrphan {
        instance_key: 7,
        stamp: Some(OrphanIncidentStamp {
            kind: OrphanKind::Cold,
            element_id: String::new(),
            reason: "r".into(),
            terminal_epoch: 0,
            target_terminated_epoch: 0,
            episode: 0,
        }),
    };
    let json = serde_json::to_string(&stamped).unwrap();
    assert_eq!(serde_json::from_str::<Command>(&json).unwrap(), stamped);
}

// #1574 review: two committed STAMPED proposals for the same outstanding loss
// must not mint two incidents. During failover a promoted member can stamp its
// parked report before an inherited quarantine entry applies, so both proposals
// commit; the second must be a no-op because the replicated incident set already
// carries an active `VariablesLost` for the instance.
#[test]
fn stamped_orphan_quarantine_dedupes_a_second_committed_proposal() {
    use crate::{OrphanIncidentStamp, OrphanKind};
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command_at(Command::DeployProcess(def), 1)
        .unwrap();
    let created = engine
        .apply_command_at(Command::create_instance("orphan"), 2)
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let mk = || Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(OrphanIncidentStamp {
            kind: OrphanKind::Resident,
            element_id: "orphan".into(),
            reason: "variables lost: spill row missing".into(),
            terminal_epoch: 0,
            target_terminated_epoch: 0,
            episode: 0,
        }),
    };
    let first = engine.apply_command_at(mk(), 50).unwrap();
    assert_eq!(
        first
            .iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1,
        "the first proposal raises the incident"
    );
    // A second committed stamped proposal for the SAME loss mints no second
    // incident (the dedup tombstone already names the instance).
    let second = engine.apply_command_at(mk(), 51).unwrap();
    assert!(
        second
            .iter()
            .all(|e| !matches!(e, Event::IncidentRaised { .. })),
        "a duplicate committed proposal mints no second incident"
    );
    // …and is a COMPLETE no-op: the first proposal emitted exactly one
    // tombstone event; the duplicate emits none.
    assert_eq!(
        first
            .iter()
            .filter(|e| matches!(e, Event::VariablesLostQuarantined { .. }))
            .count(),
        1,
        "the first proposal emits exactly one tombstone event"
    );
    assert!(
        second
            .iter()
            .all(|e| !matches!(e, Event::VariablesLostQuarantined { .. })),
        "a duplicate proposal re-emits no tombstone event"
    );
    assert!(
        second.is_empty(),
        "a duplicate proposal is a complete no-op (no events at all)"
    );
    let active = engine
        .incidents()
        .iter()
        .filter(|i| i.kind == crate::state::IncidentKind::VariablesLost)
        .count();
    assert_eq!(active, 1, "exactly one VariablesLost incident");
}

// #1574 review (inline): the dedup guard must survive COLD TIERING and terminal
// eviction. The `VariablesLost` incident record leaves hot state when its
// instance cold-spills (`snapshot_instance` drains `incidents` into the cold
// row), so a guard reading only `incidents` goes blind on exactly the replica
// that tiered — a duplicate committed proposal then mints a second incident on
// that replica while a resident replica skips it, diverging the journals. The
// replicated tombstone (`State::variables_lost_quarantined`) is residency- and
// eviction-independent, so both replicas dedup identically.
#[test]
fn stamped_orphan_quarantine_dedupes_across_cold_tiering() {
    use crate::{OrphanIncidentStamp, OrphanKind};
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mk = |key| Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(OrphanIncidentStamp {
            kind: OrphanKind::Resident,
            element_id: "orphan".into(),
            reason: "variables lost: spill row missing".into(),
            terminal_epoch: 0,
            target_terminated_epoch: 0,
            episode: 0,
        }),
    };
    let boot = || {
        let mut engine = Engine::new();
        engine
            .apply_command_at(Command::DeployProcess(def.clone()), 1)
            .unwrap();
        let created = engine
            .apply_command_at(Command::create_instance("orphan"), 2)
            .unwrap();
        let key = created.iter().find_map(|e| e.instance_key()).unwrap();
        (engine, key)
    };
    // Two replicas; both apply the first committed stamped proposal.
    let (mut resident, key) = boot();
    let (mut tiered, _) = boot();
    resident.apply_command_at(mk(key), 50).unwrap();
    tiered.apply_command_at(mk(key), 50).unwrap();
    assert_eq!(
        resident
            .incidents()
            .iter()
            .filter(|i| i.kind == crate::state::IncidentKind::VariablesLost)
            .count(),
        1
    );

    // Replica-local cold tiering on ONE replica: the incident record leaves hot
    // state there, so an incidents-only guard would now be blind on `tiered`.
    assert!(tiered.snapshot_instance(key).is_some(), "cold-shed");
    assert!(
        tiered.instance(key).is_none(),
        "precondition: instance cold on the tiered replica"
    );
    assert!(
        tiered
            .incidents()
            .iter()
            .all(|i| i.kind != crate::state::IncidentKind::VariablesLost),
        "precondition: the incident record left hot state on the tiered replica"
    );

    // A duplicate committed stamped proposal lands on BOTH replicas. The
    // resident replica dedups via its hot incident; the tiered replica must
    // dedup via the replicated tombstone — NEITHER mints a second incident.
    let dup_resident = resident.apply_command_at(mk(key), 51).unwrap();
    let dup_tiered = tiered.apply_command_at(mk(key), 51).unwrap();
    for (name, evts) in [("resident", &dup_resident), ("tiered", &dup_tiered)] {
        assert!(
            evts.iter()
                .all(|e| !matches!(e, Event::IncidentRaised { .. })),
            "{name}: a duplicate proposal mints no second incident after tiering"
        );
    }
    // Both replicas agree: exactly one VariablesLost incident, identical key
    // counters (no divergent mint on the tiered replica).
    assert_eq!(
        resident.snapshot().next_local,
        tiered.snapshot().next_local,
        "no divergent key mint across the tiered/resident split"
    );
}

// #1574 review: the dedup tombstone must be EPISODE-scoped, not lifetime. A
// permanent tombstone makes `has_active_variables_lost` return true even after
// the incident is resolved, so a LATER, distinct loss (operator replaced the
// variables, spilled again, lost the new row) is suppressed forever. Resolving
// the incident lifts the tombstone so the next loss reports fresh — while the
// tombstone still dedups duplicates of the SAME active episode.
#[test]
fn quarantine_dedup_is_episode_scoped_across_resolution() {
    use crate::{OrphanIncidentStamp, OrphanKind};
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command_at(Command::DeployProcess(def), 1)
        .unwrap();
    let created = engine
        .apply_command_at(Command::create_instance("orphan"), 2)
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    let mk = || Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(OrphanIncidentStamp {
            kind: OrphanKind::Resident,
            element_id: "orphan".into(),
            reason: "variables lost: spill row missing".into(),
            terminal_epoch: 0,
            target_terminated_epoch: 0,
            episode: 0,
        }),
    };

    // Episode 1: quarantine raises the incident and sets the tombstone.
    engine.apply_command_at(mk(), 50).unwrap();
    assert!(engine.has_active_variables_lost(key), "episode 1 active");
    let incident_key = engine
        .incidents()
        .iter()
        .find(|i| i.kind == crate::state::IncidentKind::VariablesLost)
        .unwrap()
        .key;

    // Resolve the incident: the episode ends and the tombstone lifts.
    engine
        .apply_command_at(Command::resolve_incident(incident_key), 51)
        .unwrap();
    assert!(
        !engine.has_active_variables_lost(key),
        "resolution lifts the tombstone — the episode is over"
    );

    // Episode 2: a NEW loss (replacement variables spilled and lost) must be
    // reported fresh, not suppressed by a lifetime tombstone.
    let second = engine.apply_command_at(mk(), 52).unwrap();
    assert_eq!(
        second
            .iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1,
        "a second, distinct loss after resolution raises a fresh incident"
    );
    assert!(
        second
            .iter()
            .any(|e| matches!(e, Event::VariablesLostQuarantined { .. })),
        "the second episode records a fresh tombstone"
    );
    let active = engine
        .incidents()
        .iter()
        .filter(|i| {
            i.kind == crate::state::IncidentKind::VariablesLost
                && i.state == crate::state::IncidentState::Active
        })
        .count();
    assert_eq!(active, 1, "exactly one active VariablesLost incident again");
}

/// Boots one replica of the orphan fixture: deploy, create, and set `x = 1`.
fn orphan_replica() -> (Engine, Key) {
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command_at(Command::DeployProcess(def), 1)
        .unwrap();
    let created = engine
        .apply_command_at(Command::create_instance("orphan"), 2)
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    engine
        .apply_command_at(
            Command::set_variables(key, BTreeMap::from([("x".into(), Value::Int(1))])),
            3,
        )
        .unwrap();
    (engine, key)
}

fn stamped(key: Key) -> Command {
    use crate::{OrphanIncidentStamp, OrphanKind};
    Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(OrphanIncidentStamp {
            kind: OrphanKind::Resident,
            element_id: "orphan".into(),
            reason: "variables lost: spill row missing".into(),
            terminal_epoch: 0,
            target_terminated_epoch: 0,
            episode: 0,
        }),
    }
}

// #1574 (scope B): the stamped quarantine is replica-deterministic. Applied on a
// replica where the instance is resident and on one where it is cold, it yields
// identical events, tombstones, key counters and — once the cold replica
// rehydrates — identical instance state and incidents. It carries no variable
// payload, so it cannot touch variables on either replica.
#[test]
fn stamped_quarantine_converges_resident_and_cold_replicas() {
    let (mut resident, key) = orphan_replica();
    let (mut cold, _) = orphan_replica();
    let row = cold.snapshot_instance(key).expect("cold-shed");
    assert!(cold.instance(key).is_none(), "precondition: cold replica");

    let on_resident = resident.apply_command_at(stamped(key), 50).unwrap();
    let on_cold = cold.apply_command_at(stamped(key), 50).unwrap();
    assert_eq!(on_resident, on_cold, "identical events");
    assert_eq!(
        resident.state.variables_lost_quarantined, cold.state.variables_lost_quarantined,
        "identical tombstones"
    );
    assert_eq!(resident.snapshot().next_local, cold.snapshot().next_local);

    // Rehydrate the cold replica: instance state (variables untouched) and the
    // incident set now match the resident replica exactly.
    cold.rehydrate_instance(row);
    let view = |e: &Engine| {
        let inst = e.instance(key).unwrap();
        let mut incidents: Vec<_> = e
            .incidents()
            .iter()
            .map(|i| (i.key, i.instance_key, i.kind, i.state, i.reason.clone()))
            .collect();
        incidents.sort_by_key(|i| i.0);
        let mut indexed = inst.incidents.clone();
        indexed.sort_unstable();
        (
            inst.variables.as_ref().clone(),
            inst.state,
            incidents,
            indexed,
        )
    };
    assert_eq!(
        view(&resident),
        view(&cold),
        "identical state and incidents"
    );
    assert_eq!(
        view(&resident).0.get("x"),
        Some(&Value::Int(1)),
        "no variable rollback"
    );
    assert_eq!(
        view(&cold).3.len(),
        1,
        "the incident raised while cold is indexed on the rehydrated instance"
    );

    // A later termination resolves the incident identically on both replicas
    // and lifts both tombstones.
    let end_resident = resident
        .apply_command_at(Command::cancel_instance(key), 60)
        .unwrap();
    let end_cold = cold
        .apply_command_at(Command::cancel_instance(key), 60)
        .unwrap();
    assert_eq!(end_resident, end_cold, "identical termination events");
    assert!(end_cold
        .iter()
        .any(|e| matches!(e, Event::IncidentResolved { .. })));
    assert_eq!(
        resident.state.variables_lost_quarantined, cold.state.variables_lost_quarantined,
        "identical tombstones after termination"
    );
}

// #1587 (acceptance 1 + 2): a delayed duplicate of an already-resolved
// quarantine episode raises no new incident and never touches variables. The
// stamp's replicated loss-episode id matches no live tombstone once the
// episode's incident was resolved, so the apply gate supersedes the duplicate
// instead of re-reporting it as a fresh episode (the pre-#1587 behaviour).
// The supersede emits only the engine-internal `OrphanStampSuperseded` signal
// (no incident, no tombstone, no variable write) — identical on a resident and
// a cold replica — and the `SetVariables` committed after the resolve is never
// rolled back. With no reissue sink wired (as here) the duplicate is simply
// not re-proposed; the journal-side reissue is covered by the storage tests.
#[test]
fn delayed_duplicate_after_resolve_is_a_noop_and_touches_no_variables() {
    let (mut resident, key) = orphan_replica();
    let (mut cold, _) = orphan_replica();
    // The leader stamps episode 1 once; BOTH the first proposal and its delayed
    // duplicate carry that SAME stamped command (same episode id).
    let episode1 = resident
        .orphan_incident_stamp(key, crate::OrphanKind::Resident)
        .expect("episode 1 stamps");
    assert!(
        episode1.episode > 0,
        "the leader mints a nonzero episode id"
    );
    let cmd1 = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(episode1),
    };
    let run = |engine: &mut Engine, shed: bool| {
        // Episode 1: apply the stamped proposal, then resolve its incident.
        engine.apply_command_at(cmd1.clone(), 50).unwrap();
        let incident_key = engine.state.variables_lost_quarantined[&key].incident_key;
        engine
            .apply_command_at(Command::resolve_incident(incident_key), 51)
            .unwrap();
        assert!(
            !engine.state.variables_lost_quarantined.contains_key(&key),
            "resolve lifts the tombstone"
        );
        // A `SetVariables` commits after the resolve (the intervening write the
        // repair must never roll back).
        engine
            .apply_command_at(
                Command::set_variables(key, BTreeMap::from([("x".into(), Value::Int(2))])),
                52,
            )
            .unwrap();
        let row = shed.then(|| engine.snapshot_instance(key).expect("cold-shed"));
        // The DELAYED DUPLICATE of episode 1 (the SAME stamped command) applies.
        let dup = engine.apply_command_at(cmd1.clone(), 53).unwrap();
        if let Some(row) = row {
            engine.rehydrate_instance(row);
        }
        dup
    };
    let dup_resident = run(&mut resident, false);
    let dup_cold = run(&mut cold, true);
    assert_eq!(dup_resident, dup_cold, "identical events on both replicas");
    // The supersede emits ONLY the engine-internal signal — no incident, no
    // tombstone, no variable write — so the duplicate changes no state.
    assert!(
        dup_resident
            .iter()
            .all(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
        "a delayed duplicate of a resolved episode only journals its supersede: {dup_resident:?}"
    );
    for engine in [&resident, &cold] {
        // Exactly one VariablesLost incident ever (episode 1's, now resolved) —
        // the duplicate raised none.
        assert_eq!(
            engine
                .incidents()
                .iter()
                .filter(|i| i.kind == crate::state::IncidentKind::VariablesLost)
                .count(),
            1,
            "no new incident from the delayed duplicate"
        );
        assert!(
            !engine.state.variables_lost_quarantined.contains_key(&key),
            "the duplicate re-records no tombstone"
        );
        assert_eq!(
            engine.instance(key).unwrap().variables.get("x"),
            Some(&Value::Int(2)),
            "the post-resolve SetVariables is never rolled back"
        );
    }
    assert_eq!(resident.snapshot().next_local, cold.snapshot().next_local);
}

// #1587: a GENUINELY NEW loss after a resolution is still reported. The leader
// stamps it with a FRESH episode id (its allocator advanced past episode 1's
// incident key), so the apply gate sees a new episode — not a duplicate of the
// resolved one — and raises a fresh incident.
#[test]
fn new_loss_after_resolution_is_reported_fresh() {
    let (mut engine, key) = orphan_replica();
    // Episode 1: the leader stamps, the proposal applies, the incident resolves.
    let episode1 = engine
        .orphan_incident_stamp(key, crate::OrphanKind::Resident)
        .expect("episode 1 stamps");
    engine
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(episode1.clone()),
            },
            50,
        )
        .unwrap();
    let incident_key = engine.state.variables_lost_quarantined[&key].incident_key;
    assert_eq!(
        incident_key, episode1.episode,
        "the episode id IS the incident key the proposal minted"
    );
    engine
        .apply_command_at(Command::resolve_incident(incident_key), 51)
        .unwrap();
    assert!(!engine.has_active_variables_lost(key), "episode 1 resolved");

    // Episode 2: the leader re-stamps AFTER the resolution. Its allocator has
    // advanced past episode 1's incident key, so the new stamp carries a
    // DISTINCT episode id.
    let stamp2 = engine
        .orphan_incident_stamp(key, crate::OrphanKind::Resident)
        .expect("a fresh loss stamps");
    assert_ne!(
        stamp2.episode, incident_key,
        "a new episode gets a fresh id, distinct from the resolved episode"
    );
    let second = engine
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(stamp2),
            },
            52,
        )
        .unwrap();
    assert_eq!(
        second
            .iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1,
        "a genuinely new loss after resolution raises a fresh incident"
    );
    assert!(
        second
            .iter()
            .any(|e| matches!(e, Event::VariablesLostQuarantined { .. })),
        "the new episode records a fresh tombstone"
    );
    assert!(engine.has_active_variables_lost(key), "episode 2 is active");
}

// #1587 review (allocator race): unrelated key-minting work between the
// leader's stamp and the proposal's commitment advances the replicated
// allocator, so the proposal's episode no longer matches `peek_next_key()`.
// The gate must NOT silently clear the pending report: it journals
// `OrphanStampSuperseded` (the leader's journal keeps the report and re-drains
// it), which re-stamps it at the now-current position and re-proposes it — the fresh
// quarantine still raises its `VariablesLost` incident.
#[test]
fn superseded_orphan_stamp_is_reissued_not_dropped() {
    let (mut engine, key) = orphan_replica();

    // The leader stamps the live orphan (episode = the allocator's next key).
    let stamp = engine
        .orphan_incident_stamp(key, crate::OrphanKind::Resident)
        .expect("a live orphan stamps");
    assert!(stamp.episode > 0, "nonzero episode");

    // Unrelated key-minting work commits BEFORE the proposal: a new instance
    // creation advances the shared allocator past the stamped episode.
    engine
        .apply_command_at(Command::create_instance("orphan"), 49)
        .unwrap();

    // The stamped proposal now applies SUPERSEDED: it journals the supersede
    // signal, raises NO incident, and records NO tombstone.
    let first = engine
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(stamp),
            },
            50,
        )
        .unwrap();
    assert!(
        first
            .iter()
            .any(|e| matches!(e, Event::OrphanStampSuperseded { instance_key, .. } if *instance_key == key)),
        "the stale stamp journals its supersede: {first:?}"
    );
    assert!(
        first.iter().all(|e| !matches!(
            e,
            Event::IncidentRaised { .. } | Event::VariablesLostQuarantined { .. }
        )),
        "a superseded stamp raises no incident and records no tombstone: {first:?}"
    );
    assert!(
        !engine.has_active_variables_lost(key),
        "no incident raised by the superseded proposal"
    );

    // The reissue: the leader RE-STAMPS at the allocator's now-current position
    // and re-proposes. That proposal applies and raises the incident — the
    // fresh quarantine is never lost to the allocator race.
    let restamp = engine
        .orphan_incident_stamp(key, crate::OrphanKind::Resident)
        .expect("the reissue re-stamps");
    let second = engine
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(restamp),
            },
            51,
        )
        .unwrap();
    assert_eq!(
        second
            .iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1,
        "the re-stamped re-proposal raises the VariablesLost incident: {second:?}"
    );
    assert!(
        engine.has_active_variables_lost(key),
        "the fresh quarantine applies after reissue"
    );
}

// #1587 review (allocator race, replica-determinism): the supersede decision
// is a pure function of replicated state, so a resident and a cold replica
// emit the identical `OrphanStampSuperseded` frame and stay converged.
#[test]
fn superseded_orphan_stamp_is_replica_deterministic() {
    let (mut resident, key) = orphan_replica();
    let (mut cold, _) = orphan_replica();
    let stamp = resident
        .orphan_incident_stamp(key, crate::OrphanKind::Resident)
        .expect("a live orphan stamps");
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(stamp),
    };
    // Advance BOTH replicas' allocators identically (the replicated work that
    // raced the proposal), then apply the same stamped command to each.
    for engine in [&mut resident, &mut cold] {
        engine
            .apply_command_at(Command::create_instance("orphan"), 49)
            .unwrap();
    }
    let a = resident.apply_command_at(command.clone(), 50).unwrap();
    let b = cold.apply_command_at(command, 50).unwrap();
    assert_eq!(a, b, "identical supersede frames on both replicas");
    assert!(
        a.iter()
            .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
        "both replicas journal the supersede"
    );
    assert_eq!(resident.snapshot().next_local, cold.snapshot().next_local);
}

// #1574 review (cancellation race): an orphan report can be queued before the
// instance is cancelled and its stamped proposal commit AFTER the cancel. The
// replicated apply must then be a deterministic no-op — no incident, no
// tombstone — for a resident terminal instance. (Absent targets are gated by
// the host journal, which alone can tell cold-live from evicted.)
#[test]
fn stamped_orphan_quarantine_is_a_noop_for_terminal_instance() {
    use crate::{OrphanIncidentStamp, OrphanKind};
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command_at(Command::DeployProcess(def), 1)
        .unwrap();
    let created = engine
        .apply_command_at(Command::create_instance("orphan"), 2)
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();
    engine
        .apply_command_at(Command::cancel_instance(key), 3)
        .unwrap();
    let after_cancel = engine
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(OrphanIncidentStamp {
                    kind: OrphanKind::Resident,
                    element_id: "orphan".into(),
                    reason: "variables lost: spill row missing".into(),
                    terminal_epoch: 0,
                    target_terminated_epoch: 0,
                    episode: 0,
                }),
            },
            50,
        )
        .unwrap();
    assert!(
        after_cancel.is_empty(),
        "a proposal applying after cancel is a complete no-op: {after_cancel:?}"
    );
    assert!(!engine.has_active_variables_lost(key));

    // A replica that has ALREADY EVICTED the terminal instance (eviction is
    // replica-local in timing) must reach the same decision from replicated
    // state alone.
    assert!(engine.evict_instance(key), "terminal instance evicts");
    assert!(engine.instance(key).is_none());
    let after_evict = engine
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: key,
                stamp: Some(OrphanIncidentStamp {
                    kind: OrphanKind::Cold,
                    element_id: String::new(),
                    reason: "variables lost: cold instance row missing".into(),
                    terminal_epoch: 0,
                    target_terminated_epoch: 0,
                    episode: 0,
                }),
            },
            51,
        )
        .unwrap();
    assert!(
        after_evict.is_empty(),
        "evicted terminal instance: identical no-op: {after_evict:?}"
    );
}

// #1574 review (terminal-history eviction): the terminal gate's replicated
// `recently_terminated` ring is BOUNDED — once more than
// [`RECENTLY_TERMINATED_CAP`] terminal transitions commit while a stamped
// proposal is still in flight, the ring no longer names the instance. The gate
// must still decide IDENTICALLY on every replica: residency is replica-local,
// so the gate must never consult it — a replica retaining the terminal
// instance and one that evicted it must raise (or no-op) together, never mint
// a key on one alone. The leader's stamp
// carries the replicated terminal epoch at proposal time; the apply gate reads
// the epoch distance against the ring's coverage, which is replicated state, so
// the resident/evicted split after the ring wraps cannot diverge.
#[test]
fn stamped_orphan_quarantine_after_ring_wrap_is_a_uniform_noop() {
    use crate::OrphanKind;
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let boot = || {
        let mut engine = Engine::new();
        engine
            .apply_command_at(Command::DeployProcess(def.clone()), 1)
            .unwrap();
        let created = engine
            .apply_command_at(Command::create_instance("orphan"), 2)
            .unwrap();
        let key = created.iter().find_map(|e| e.instance_key()).unwrap();
        (engine, key)
    };
    // Three replicas with identical journals: the LEADER plus a follower that
    // retains the terminal instance and a follower that evicts it. The orphan
    // report is queued while the instance lives; the cancel commits BEFORE the
    // leader's drainer stamps it (the real flight sequence: report queued →
    // cancel commits → leader stamps → the proposal commits).
    let (mut leader, key) = boot();
    let (mut resident, _) = boot();
    let (mut evicted, _) = boot();
    for replica in [&mut leader, &mut resident, &mut evicted] {
        replica
            .apply_command_at(Command::cancel_instance(key), 3)
            .unwrap();
    }
    // The leader already evicted its terminal shell (eviction is
    // replica-local), so it still stamps — and the stamp carries the
    // POST-cancel terminal epoch, which is what lets the apply gate prove the
    // cancel preceded the stamp even after the ring wraps.
    assert!(
        leader.evict_instance(key),
        "leader evicted its terminal shell"
    );
    let stamp = leader
        .orphan_incident_stamp(key, OrphanKind::Resident)
        .expect("an evicted (cold-looking) instance still stamps");
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(stamp),
    };
    // … then MORE THAN the ring's capacity of further terminal transitions
    // commit while the proposal is still in flight, wrapping the ring.
    // Each filler is a start→end process: its create's RTC drain completes it
    // at once, so every create is one terminal transition (a completed
    // instance rejects CancelInstance — terminal instances are not
    // cancellable).
    let filler = ProcessBuilder::new("filler")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap();
    for replica in [&mut leader, &mut resident, &mut evicted] {
        replica
            .apply_command_at(Command::DeployProcess(filler.clone()), 4)
            .unwrap();
    }
    let mut clock = 10u64;
    for _ in 0..crate::state::RECENTLY_TERMINATED_CAP {
        for replica in [&mut leader, &mut resident, &mut evicted] {
            replica
                .apply_command_at(Command::create_instance("filler"), clock)
                .unwrap();
        }
        clock += 1;
    }
    // Replica-local divergence: ONE follower evicts the terminal instance.
    assert!(evicted.evict_instance(key), "terminal instance evicts");
    assert!(evicted.instance(key).is_none());
    assert!(
        resident.instance(key).is_some(),
        "the other replica retains it"
    );

    // The delayed proposal finally commits on both. The resident replica
    // no-ops via residency; the evicted replica must reach the SAME decision —
    // no incident, no tombstone, no key mint.
    let on_resident = resident.apply_command_at(command.clone(), clock).unwrap();
    let on_evicted = evicted.apply_command_at(command, clock).unwrap();
    assert!(
        on_resident.is_empty(),
        "resident replica: terminal no-op: {on_resident:?}"
    );
    assert_eq!(
        on_resident, on_evicted,
        "the evicted replica decides identically after the ring wraps"
    );
    assert!(
        on_evicted
            .iter()
            .all(|e| !matches!(e, Event::IncidentRaised { .. })),
        "no incident on the evicted replica: {on_evicted:?}"
    );
    // No divergent key mint: a minted incident key would have advanced the
    // allocator past the shared journal, and the events themselves are
    // byte-identical (asserted above) — so both replicas stand identical.
    assert_eq!(
        resident.state().terminal_epoch,
        evicted.state().terminal_epoch,
        "identical replicated terminal epochs"
    );
}

// #1574 review (terminal-history eviction, other half): a stamp minted BEFORE
// the instance terminated must not be suppressed by an epoch distance the ring
// can no longer explain. When the proposal was in flight longer than the whole
// ring window, the gate cannot prove the terminal transition followed the
// stamp — it fails OPEN (raise the incident) on every replica identically,
// preserving the pre-epoch behaviour for a genuinely stale stamp.
#[test]
fn stamped_orphan_quarantine_with_a_stale_stamp_still_raises() {
    use crate::OrphanKind;
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let boot = || {
        let mut engine = Engine::new();
        engine
            .apply_command_at(Command::DeployProcess(def.clone()), 1)
            .unwrap();
        let created = engine
            .apply_command_at(Command::create_instance("orphan"), 2)
            .unwrap();
        let key = created.iter().find_map(|e| e.instance_key()).unwrap();
        (engine, key)
    };
    let (mut resident, key) = boot();
    let (mut evicted, _) = boot();
    // The stamp predates the terminal transition (the leader stamped while the
    // instance was live, one terminal epoch earlier). The stamp is a LEGACY
    // (pre-#1587) one — `episode: 0` — so the apply gate stays episode-blind
    // and decides on the terminal gate alone (a nonzero episode would no-op as
    // a duplicate-of-a-resolved-episode once no tombstone is live, which is
    // not what this terminal-gate test exercises).
    let stamp = resident
        .orphan_incident_stamp(key, OrphanKind::Resident)
        .expect("a live instance stamps");
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(crate::OrphanIncidentStamp {
            episode: 0,
            ..stamp
        }),
    };

    // The instance terminates and the ring wraps PAST the stamp's epoch (more
    // terminal transitions after the cancel than the ring holds).
    for replica in [&mut resident, &mut evicted] {
        replica
            .apply_command_at(Command::cancel_instance(key), 3)
            .unwrap();
    }
    // Each filler is a start→end process: its create's RTC drain completes it
    // at once, so every create is one terminal transition (a completed
    // instance rejects CancelInstance — terminal instances are not
    // cancellable).
    let filler = ProcessBuilder::new("filler")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap();
    for replica in [&mut resident, &mut evicted] {
        replica
            .apply_command_at(Command::DeployProcess(filler.clone()), 4)
            .unwrap();
    }
    let mut clock = 10u64;
    for _ in 0..crate::state::RECENTLY_TERMINATED_CAP + 1 {
        for replica in [&mut resident, &mut evicted] {
            replica
                .apply_command_at(Command::create_instance("filler"), clock)
                .unwrap();
        }
        clock += 1;
    }
    // ONLY one replica evicts the terminal instance: residency is
    // replica-local, so the gate must not consult it (stamp-before-cancel
    // divergence) — both replicas must still decide identically.
    assert!(resident.instance(key).is_some());
    assert!(evicted.evict_instance(key));

    // The stamp's epoch is now further back than the ring reaches: the gate
    // cannot prove the cancel followed the stamp, so it raises on BOTH
    // replicas identically (fail-open, replica-deterministic).
    let on_a = resident.apply_command_at(command.clone(), clock).unwrap();
    let on_b = evicted.apply_command_at(command, clock).unwrap();
    assert_eq!(on_a, on_b, "both replicas decide identically");
    assert_eq!(
        on_a.iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1,
        "a stale stamp (epoch beyond the ring's reach) still raises: {on_a:?}"
    );
}

// #1574 review (review 5899722557): the epoch-distance gate must not suppress a
// LIVE orphan when an UNRELATED instance terminates between stamping and
// commitment. The global `terminal_epoch` counts every terminal transition, so
// a stamp at epoch 1 followed by one unrelated completion (epoch 1 -> 2) yields
// `distance = 1`, within the ring's coverage — the old gate read that as "the
// target terminated after the stamp" and no-opped, permanently losing a live
// orphan report (the journal settles the no-op; discovery already cleared the
// spill flag). The gate must decide from the TARGET's replicated lifecycle
// validity, not the global epoch distance: the target never terminated, so the
// incident must be raised.
#[test]
fn stamped_orphan_quarantine_after_an_unrelated_completion_still_raises() {
    use crate::OrphanKind;
    // The orphan process parks on a service task (never completes), so its
    // instance stays LIVE for the whole scenario.
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let boot = || {
        let mut engine = Engine::new();
        engine
            .apply_command_at(Command::DeployProcess(def.clone()), 1)
            .unwrap();
        let created = engine
            .apply_command_at(Command::create_instance("orphan"), 2)
            .unwrap();
        let key = created.iter().find_map(|e| e.instance_key()).unwrap();
        (engine, key)
    };
    let (mut resident, key) = boot();
    let (mut cold, _) = boot();

    // An unrelated instance completes BEFORE the stamp, so the leader stamps at
    // terminal_epoch = 1 (the review's exact scenario: "stamped at
    // terminal_epoch = 1"). A start->end process completes in its create's RTC
    // drain.
    let filler = ProcessBuilder::new("filler")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap();
    for replica in [&mut resident, &mut cold] {
        replica
            .apply_command_at(Command::DeployProcess(filler.clone()), 3)
            .unwrap();
        replica
            .apply_command_at(Command::create_instance("filler"), 4)
            .unwrap();
    }

    // The leader stamps the LIVE orphan at terminal_epoch = 1. As above, the
    // stamp is made LEGACY (`episode: 0`) so the apply gate stays episode-blind
    // and decides on the terminal gate alone — this test pins the terminal
    // gate's target-specificity, not the episode dedup.
    let stamp = resident
        .orphan_incident_stamp(key, OrphanKind::Resident)
        .expect("a live instance stamps");
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(crate::OrphanIncidentStamp {
            episode: 0,
            ..stamp
        }),
    };

    // A SECOND unrelated instance completes before the proposal commits,
    // advancing the global terminal epoch 1 -> 2 (distance = 1, within the
    // ring's coverage — the false positive the review cites).
    for replica in [&mut resident, &mut cold] {
        replica
            .apply_command_at(Command::create_instance("filler"), 5)
            .unwrap();
    }
    // Replica-local divergence: one replica cold-tiers the (still live) orphan.
    assert!(cold.snapshot_instance(key).is_some(), "cold-shed");
    assert!(cold.instance(key).is_none(), "precondition: cold replica");
    assert!(
        resident.instance(key).is_some(),
        "the other replica retains it"
    );

    // The proposal commits on both. The orphan is LIVE (it never terminated), so
    // BOTH replicas must raise the incident — the unrelated completion must not
    // read as the target's termination. The gate is target-specific: it no-ops
    // only when the TARGET is provably terminal (its own `terminated_epoch`, the
    // ring, or the stamped target epoch), never on the global epoch distance, so
    // an unrelated completion advancing the epoch is correctly ignored.
    let on_resident = resident.apply_command_at(command.clone(), 50).unwrap();
    let on_cold = cold.apply_command_at(command, 50).unwrap();
    assert_eq!(
        on_resident, on_cold,
        "resident and cold replicas decide identically (target-specific gate)"
    );
    assert_eq!(
        on_resident
            .iter()
            .filter(|e| matches!(e, Event::IncidentRaised { .. }))
            .count(),
        1,
        "a live orphan is NOT suppressed by an unrelated completion: {on_resident:?}"
    );
}

// #1574 review (review 5899722557), defect-class guard: the cold/evicted path
// must decide IDENTICALLY to the resident path when a leader-stamped orphan's
// target terminated BEFORE the stamp but the leader had already evicted its
// shell (so the stamp's `target_terminated_epoch` is recovered from the ring),
// and the ring then wraps past it. The resident replica no-ops on the target's
// own `terminated_epoch`; the cold replica must reach the same no-op from the
// stamped target epoch — never raise while the resident stays silent, which
// would split the journals (incident + key mint on one, none on the other).
#[test]
fn stamped_orphan_quarantine_cold_path_matches_resident_after_wrap() {
    use crate::OrphanKind;
    let def = ProcessBuilder::new("orphan")
        .start_event("start")
        .service_task("work", "demo-work")
        .end_event("end")
        .connect("start", "work")
        .connect("work", "end")
        .build()
        .unwrap();
    let boot = || {
        let mut engine = Engine::new();
        engine
            .apply_command_at(Command::DeployProcess(def.clone()), 1)
            .unwrap();
        let created = engine
            .apply_command_at(Command::create_instance("orphan"), 2)
            .unwrap();
        let key = created.iter().find_map(|e| e.instance_key()).unwrap();
        (engine, key)
    };
    let (mut leader, key) = boot();
    let (mut resident, _) = boot();
    let (mut evicted, _) = boot();
    // The target terminates on every replica; the leader then evicts its shell
    // (eviction is replica-local), so it stamps with the target's terminal epoch
    // recovered from the replicated ring.
    for replica in [&mut leader, &mut resident, &mut evicted] {
        replica
            .apply_command_at(Command::cancel_instance(key), 3)
            .unwrap();
    }
    assert!(
        leader.evict_instance(key),
        "leader evicted its terminal shell"
    );
    let stamp = leader
        .orphan_incident_stamp(key, OrphanKind::Resident)
        .expect("an evicted (cold-looking) instance still stamps");
    assert!(
        stamp.target_terminated_epoch > 0,
        "the leader recovers the target's terminal epoch from the ring"
    );
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(stamp),
    };
    // The ring wraps past the target's terminal record.
    let filler = ProcessBuilder::new("filler")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap();
    for replica in [&mut leader, &mut resident, &mut evicted] {
        replica
            .apply_command_at(Command::DeployProcess(filler.clone()), 4)
            .unwrap();
    }
    let mut clock = 10u64;
    for _ in 0..crate::state::RECENTLY_TERMINATED_CAP {
        for replica in [&mut leader, &mut resident, &mut evicted] {
            replica
                .apply_command_at(Command::create_instance("filler"), clock)
                .unwrap();
        }
        clock += 1;
    }
    // Replica-local divergence: ONE replica evicts the terminal target.
    assert!(evicted.evict_instance(key));
    assert!(resident.instance(key).is_some());

    // Both must no-op identically: the resident via its own `terminated_epoch`,
    // the evicted via the stamped target epoch.
    let on_resident = resident.apply_command_at(command.clone(), clock).unwrap();
    let on_evicted = evicted.apply_command_at(command, clock).unwrap();
    assert_eq!(
        on_resident, on_evicted,
        "cold and resident replicas decide identically after the wrap"
    );
    assert!(
        on_evicted
            .iter()
            .all(|e| !matches!(e, Event::IncidentRaised { .. })),
        "no incident on the evicted replica: {on_evicted:?}"
    );
}

#[test]
fn dotted_io_target_past_the_stored_depth_is_an_io_mapping_incident() {
    // #2390: each dotted segment nests the value one level. A target that
    // composes a value deeper than the stored bound would be journaled and
    // then fail to decode; it must raise IO_MAPPING_ERROR instead. The class
    // covers a composed path at the bound + 1 and an over-long path.
    for segments in [crate::model::MAX_STORED_VALUE_DEPTH + 1, 80] {
        let target = vec!["a"; segments].join(".");
        let def = ProcessBuilder::new("io-deep-target")
            .start_event("s")
            .service_task("t", "work")
            .with_io(
                "t",
                crate::model::IoMapping {
                    inputs: vec![crate::model::Mapping {
                        source: "=1".to_string(),
                        target,
                    }],
                    outputs: Vec::new(),
                },
            )
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        engine
            .apply_command(Command::create_instance_with("io-deep-target", vars(&[])))
            .unwrap();
        let active = engine.active_incidents();
        assert_eq!(active.len(), 1, "{segments}: {active:?}");
        assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
        assert!(
            active[0].reason.contains("maximum stored depth"),
            "{segments}: {:?}",
            active[0].reason
        );
    }
}

#[test]
fn dotted_io_target_at_the_stored_depth_is_accepted() {
    let target = vec!["a"; crate::model::MAX_STORED_VALUE_DEPTH].join(".");
    let def = ProcessBuilder::new("io-ok-target")
        .start_event("s")
        .service_task("t", "work")
        .with_io(
            "t",
            crate::model::IoMapping {
                inputs: vec![crate::model::Mapping {
                    source: "=1".to_string(),
                    target,
                }],
                outputs: Vec::new(),
            },
        )
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with("io-ok-target", vars(&[])))
        .unwrap();
    assert!(engine.active_incidents().is_empty());
}

#[test]
fn deep_adhoc_activation_variables_in_a_job_result_are_refused() {
    // #2390: a worker's ad-hoc result seeds journaled tool variables, so the
    // ingress depth check must visit them even with empty top-level variables.
    let mut deep = Value::Int(1);
    for _ in 0..crate::model::MAX_STORED_VALUE_DEPTH {
        deep = Value::List(vec![deep]);
    }
    let mut c = Command::complete_job_with(1, BTreeMap::new());
    if let Command::CompleteJob { adhoc_result, .. } = &mut c {
        *adhoc_result = Some(crate::model::AdHocJobResult {
            activate_elements: vec![crate::model::AdHocActivateElement {
                element_id: "tool".into(),
                variables: BTreeMap::from([("v".to_string(), deep)]),
            }],
            ..Default::default()
        });
    }
    assert!(c.payload_value_too_deep());
    let mut engine = Engine::new();
    assert_eq!(
        engine.apply_command(c).unwrap_err(),
        EngineError::ValueTooDeep {
            max: crate::model::MAX_STORED_VALUE_DEPTH
        }
    );
}

/// #2390: the multi-instance `outputElement` is stored one level down, inside
/// the output collection, so an element at the stored-depth limit is refused
/// (an incident) rather than composed into a collection the engine itself
/// could not read back; one level shallower is accepted.
#[test]
fn multi_instance_output_element_is_bounded_by_the_composed_collection_depth() {
    for (extra, expect_incident) in [(0usize, true), (1, false)] {
        let mut deep = Value::Int(1);
        for _ in (1 + extra)..crate::model::MAX_STORED_VALUE_DEPTH {
            deep = Value::List(vec![deep]);
        }
        let def = ProcessBuilder::new("mi-deep")
            .start_event("start")
            .service_task("each", "handle")
            .with_multi_instance(
                "each",
                crate::model::MultiInstance {
                    input_collection: "=items".to_string(),
                    input_element: Some("item".to_string()),
                    output_collection: Some("results".to_string()),
                    // Not a bare variable: that form seeds a child-local `null` (#1518).
                    output_element: Some("=[deep][1]".to_string()),
                    completion_condition: None,
                    cancel_remaining_instances: false,
                    sequential: false,
                },
            )
            .end_event("done")
            .connect("start", "each")
            .connect("each", "done")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        engine
            .apply_command(Command::create_instance_with(
                "mi-deep",
                vars(&[("items", Value::List(vec![Value::Int(1)])), ("deep", deep)]),
            ))
            .unwrap();
        let jobs = engine.activate_jobs("handle", "W", 10, 1_000, 0);
        assert_eq!(jobs.len(), 1);
        engine
            .apply_command(Command::complete_job_with(jobs[0].key, BTreeMap::new()))
            .unwrap();
        let active = engine.active_incidents();
        if expect_incident {
            assert_eq!(active.len(), 1, "{active:?}");
            assert!(
                active[0].reason.contains("maximum stored depth"),
                "{:?}",
                active[0].reason
            );
        } else {
            assert!(active.is_empty(), "{active:?}");
        }
    }
}
