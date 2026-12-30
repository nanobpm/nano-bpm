//! `call_activity` engine tests (slice 7 of #1201), extracted verbatim.
use super::*;

// zeebe-cells: event:end:terminate
#[test]
fn subprocess_terminate_end_terminates_a_call_activity_child_in_its_scope() {
    // A terminate end inside a sub-process must also reap a call-activity CHILD
    // process instance spawned from that scope — the child is a separate instance
    // `scope_descendants` cannot see, so without explicit termination it (and its
    // jobs) would keep running with no parent token.
    //
    //  orch: start -> sub -> after(svc) -> done
    //  sub:  sub_start -> split =< c1(call "leaf"), trigger(svc) -> inner_stop(terminate) >
    let leaf = ProcessBuilder::new("leaf")
        .start_event("ls")
        .service_task("leaf_work", "leaf-job")
        .end_event("le")
        .connect("ls", "leaf_work")
        .connect("leaf_work", "le")
        .build()
        .unwrap();
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .parallel_gateway("split")
        .contained_in("split", "sub")
        .call_activity("c1", "leaf")
        .contained_in("c1", "sub")
        .service_task("trigger", "trigger-job")
        .contained_in("trigger", "sub")
        .terminate_end_event("inner_stop")
        .contained_in("inner_stop", "sub")
        .service_task("after", "after-job")
        .end_event("done")
        .connect("start", "sub")
        .connect("sub_start", "split")
        .connect("split", "c1")
        .connect("split", "trigger")
        .connect("trigger", "inner_stop")
        .connect("sub", "after")
        .connect("after", "done")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(leaf)).unwrap();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // The call activity spawned a distinct child parked on its own job; the
    // trigger branch parks on its own job.
    let child_key = engine
        .pending_jobs()
        .iter()
        .find(|j| j.job_type == "leaf-job")
        .expect("leaf child parked on its job")
        .instance_key;
    assert_ne!(child_key, instance_key);
    assert!(engine
        .pending_jobs()
        .iter()
        .any(|j| j.job_type == "trigger-job"));

    // Completing the trigger drives its token into the sub-process terminate end.
    let events = complete_one(&mut engine, "trigger-job");

    // The call-activity child in the terminated scope is terminated too, and its
    // job cancelled with it.
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceTerminated { instance_key: ik, .. } if *ik == child_key
    )));
    assert_eq!(
        engine.instance(child_key).unwrap().state,
        crate::state::ProcessInstanceState::Terminated
    );
    assert!(!engine
        .pending_jobs()
        .iter()
        .any(|j| j.job_type == "leaf-job"));

    // The parent continues past the sub-process; the parent instance itself is
    // NOT terminated.
    assert!(events.iter().any(|e| matches!(
        e,
        Event::SequenceFlowTaken { from, to, .. } if from == "sub" && to == "after"
    )));
    assert!(!events.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceTerminated { instance_key: ik, .. } if *ik == instance_key
    )));
    assert_eq!(
        engine.instance(instance_key).unwrap().state,
        crate::state::ProcessInstanceState::Active
    );
}

#[test]
fn top_level_terminate_end_in_a_called_process_completes_the_parent_call_activity() {
    // A terminate end in a CALLED process ends only that child instance (Zeebe/
    // BPMN: terminate never propagates out of its own process). The child is the
    // root scope of its own instance, so a top-level terminate end COMPLETES it
    // (#1085 — `PROCESS -> ELEMENT_COMPLETED`, only inner tokens TERMINATED). The
    // parent's call activity then completes normally and the parent continues on
    // its outgoing flow — the parent must not be left parked forever, nor
    // terminated.
    //
    //  phase (called): ps -> psplit =< work(svc), trg(svc) -> stop(terminate) >
    //  orch:           start -> c1(call "phase") -> end
    let phase = ProcessBuilder::new("phase")
        .start_event("ps")
        .parallel_gateway("psplit")
        .service_task("work", "work-job")
        .service_task("trg", "trg-job")
        .terminate_end_event("stop")
        .connect("ps", "psplit")
        .connect("psplit", "work")
        .connect("psplit", "trg")
        .connect("trg", "stop")
        .build()
        .unwrap();
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "phase")
        .end_event("end")
        .connect("start", "c1")
        .connect("c1", "end")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(phase)).unwrap();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    let child_key = engine
        .pending_jobs()
        .first()
        .expect("child parked on its jobs")
        .instance_key;
    assert_ne!(child_key, parent_key);
    assert_eq!(engine.pending_jobs().len(), 2);

    // Completing the child's trg job drives its token into the top-level
    // terminate end of the called process.
    let events = complete_one(&mut engine, "trg-job");

    // The child completes (its sibling work token cancelled), and its terminal
    // record is COMPLETED, not TERMINATED (#1085)...
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCompleted { instance_key: ik } if *ik == child_key
    )));
    assert!(!events.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceTerminated { instance_key: ik, .. } if *ik == child_key
    )));
    // ...and the terminate does NOT propagate to the parent: the call activity
    // completes and the parent runs to ordinary completion.
    assert!(!events.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceTerminated { instance_key: ik, .. } if *ik == parent_key
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::SequenceFlowTaken { from, to, .. } if from == "c1" && to == "end"
    )));
    assert!(engine.is_completed(parent_key));
    assert!(engine.is_completed(child_key));
    assert_eq!(
        engine.instance(child_key).unwrap().state,
        crate::state::ProcessInstanceState::Completed
    );
}

/// Issue #1170 regression — the NORMAL (non-boundary) completion of a
/// multi-instance CALL ACTIVITY must drain the loop. This PR taught
/// `run_mi_child_behaviour` to spawn a real callee process instance per loop
/// item; without a matching completion route a callee that finishes normally is
/// handled by `complete_call_activity`, which takes the activity's outgoing flow
/// and never emits `MultiInstanceChildCompleted` — so the callee's key stays in
/// the body's `active` set and the loop hangs forever. Assert the loop drains,
/// aggregates each callee's output through the MI `outputElement`, and completes.
#[test]
fn multi_instance_call_activity_completes_normally_and_aggregates_output() {
    // callee: cs -> ct("work") -> ce. The "work" job completes with a `result`
    // variable that propagates back (propagateAllChildVariables defaults true).
    let callee = ProcessBuilder::new("callee")
        .start_event("cs")
        .service_task("ct", "work")
        .end_event("ce")
        .connect("cs", "ct")
        .connect("ct", "ce")
        .build()
        .unwrap();
    // start -> each(MI call "callee", outputElement `=result`) -> sink -> end.
    let def = ProcessBuilder::new("mi-call")
        .start_event("start")
        .call_activity("each", "callee")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: Some("results".to_string()),
                output_element: Some("=result".to_string()),
                completion_condition: None,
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
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "mi-call",
            vars(&[("items", Value::List(vec![Value::Int(10), Value::Int(20)]))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // Two callee instances, each parked on its "work" job.
    let jobs = engine.activate_jobs("work", "W", 10, 60_000, 0);
    assert_eq!(jobs.len(), 2, "one callee per loop item");
    assert_eq!(engine.instance(key).unwrap().multi_instances.len(), 1);

    // Complete each callee's job with a distinct `result` echoing its item — out
    // of collection order, to prove index-based aggregation survives the route.
    let mut ordered = jobs.clone();
    ordered.sort_by_key(|j| {
        std::cmp::Reverse(j.variables.get("item").and_then(Value::as_f64).unwrap() as i64)
    });
    for job in &ordered {
        let item = job.variables.get("item").cloned().unwrap();
        assert!(!engine.is_completed(key), "loop must not drain early");
        engine
            .apply_command(Command::complete_job_with_result(
                job.key,
                BTreeMap::from([("result".to_string(), item)]),
                crate::model::AdHocJobResult::default(),
            ))
            .unwrap();
    }

    // The loop drained: its runtime record is gone and the token advanced to the
    // sink task (so the aggregate is still observable on the still-active
    // instance). Results are ordered by loop index regardless of completion order.
    assert!(
        engine.instance(key).unwrap().multi_instances.is_empty(),
        "the multi-instance runtime record is cleared — the loop did not hang (#1170)"
    );
    assert!(
        engine
            .state()
            .jobs
            .values()
            .any(|j| j.job_type == "sink-work" && matches!(j.state, state::JobState::Created)),
        "the loop advanced to the activity's outgoing flow exactly once"
    );
    assert_eq!(
        engine.instance(key).unwrap().variables.get("results"),
        Some(&Value::List(vec![Value::Int(10), Value::Int(20)])),
        "each callee's propagated `result` aggregates through the MI outputElement in order"
    );
}

/// Issue #1175 (gap 2) — a CALL-ACTIVITY multi-instance child's `zeebe:input`
/// mappings must be evaluated exactly once, into the isolated child PROCESS
/// scope, and the callee-id `=calledElement` expression must NOT see the callee's
/// own input-mapped locals. `activate_mi_child` used to apply the mappings into
/// the child scope and ALSO hand that mapped view to `spawn_call_activity_child`,
/// which re-applied them (a second evaluation that compounds for a self-
/// referencing mapping) and let the callee-id expression resolve against the
/// contaminated view.
#[test]
fn multi_instance_call_activity_child_applies_inputs_once_and_keeps_callee_id_clean() {
    // callee "target-proc": start -> cw("callee-work") -> end.
    let callee = ProcessBuilder::new("target-proc")
        .start_event("cs")
        .service_task("cw", "callee-work")
        .end_event("ce")
        .connect("cs", "cw")
        .connect("cw", "ce")
        .build()
        .unwrap();
    // Parent: the callee id lives in `callee` = "target-proc". Two inputs:
    //  - `callee` := "WRONG-proc"  (would derail the callee-id if it leaked)
    //  - `n`      := n + 1         (self-referencing — doubles if applied twice)
    let def = ProcessBuilder::new("mi-call")
        .start_event("start")
        .call_activity("each", "=callee")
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
                inputs: vec![
                    crate::model::Mapping {
                        source: "=\"WRONG-proc\"".to_string(),
                        target: "callee".to_string(),
                    },
                    crate::model::Mapping {
                        source: "=n + 1".to_string(),
                        target: "n".to_string(),
                    },
                ],
                outputs: vec![],
            },
        )
        .end_event("done")
        .connect("start", "each")
        .connect("each", "done")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "mi-call",
            vars(&[
                ("items", Value::List(vec![Value::Int(1)])),
                ("callee", Value::Str("target-proc".to_string())),
                ("n", Value::Int(1)),
            ]),
        ))
        .unwrap();

    // The callee-id `=callee` resolved against the un-contaminated view
    // ("target-proc"), so a real callee spawned and parked on its work job. On
    // `main` the input-mapped `callee`="WRONG-proc" derailed the lookup into an
    // unknown-callee incident and no child spawned.
    assert!(
        engine.active_incidents().is_empty(),
        "no unknown-callee incident — the callee-id ignored the input-mapped locals (gap 2)"
    );
    let jobs = engine.activate_jobs("callee-work", "W", 10, 60_000, 0);
    assert_eq!(jobs.len(), 1, "the real callee (target-proc) was spawned");
    // The self-referencing `n := n + 1` mapping was applied EXACTLY ONCE into the
    // child seed (1 -> 2). Applied twice (the old double-eval) it would be 3.
    assert_eq!(
        jobs[0].variables.get("n"),
        Some(&Value::Int(2)),
        "call-activity input mappings applied exactly once into the child (gap 2)"
    );
    // And the input mapping did reach the child seed (it seeds the child process).
    assert_eq!(
        jobs[0].variables.get("callee"),
        Some(&Value::Str("WRONG-proc".to_string())),
        "the input mapping still seeds the isolated child process scope"
    );
}

/// Issue #1175 (gap 3) — a failed CALL-ACTIVITY spawn on a multi-instance child
/// must re-drive MI-aware on incident resolution: the retry must re-evaluate the
/// callee id (and the input mappings) against the CHILD's scope, which carries
/// the per-child `inputElement`/`loopCounter` bindings. The generic spawn retry
/// used to evaluate against the enclosing MI-body scope, which does not carry
/// those bindings, so a callee-id `=item` (or a mapping reading `loopCounter`)
/// failed again on resolution and the loop never advanced.
#[test]
fn multi_instance_call_activity_spawn_retry_is_mi_aware() {
    // callee "callee-1": start -> cw("callee-work") -> end.
    let callee = ProcessBuilder::new("callee-1")
        .start_event("cs")
        .service_task("cw", "callee-work")
        .end_event("ce")
        .connect("cs", "cw")
        .connect("cw", "ce")
        .build()
        .unwrap();
    // The callee id is the per-child `inputElement` (`=item`). Its value only
    // exists in the child scope, so a non-MI-aware retry cannot resolve it.
    let def = ProcessBuilder::new("mi-call")
        .start_event("start")
        .call_activity("each", "=item")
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
        .end_event("done")
        .connect("start", "each")
        .connect("each", "done")
        .build()
        .unwrap();

    let mut engine = Engine::new();
    // Deploy ONLY the parent first: the callee is not yet deployed, so the child
    // spawn parks a CalledElementError incident.
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "mi-call",
            vars(&[(
                "items",
                Value::List(vec![Value::Str("callee-1".to_string())]),
            )]),
        ))
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(
        active.len(),
        1,
        "the undeployed callee parks one spawn incident"
    );
    assert_eq!(active[0].kind, state::IncidentKind::CalledElementError);
    let incident_key = active[0].key;

    // Deploy the callee, then resolve the incident. The MI-aware retry must
    // re-evaluate `=item` against the child scope (item = "callee-1") and spawn.
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();

    assert!(
        engine.active_incidents().is_empty(),
        "the MI-aware spawn retry resolved the callee id from the child bindings (gap 3)"
    );
    let jobs = engine.activate_jobs("callee-work", "W", 10, 60_000, 0);
    assert_eq!(
        jobs.len(),
        1,
        "the retry spawned the real callee for the MI child (gap 3)"
    );
}

/// Issue #1170 regression — an EARLY multi-instance completion (satisfied
/// `completionCondition`) that cancels a still-running call-activity child must
/// terminate that child's separate callee process instance, not just the child
/// token. `cancel_mi_child_events` only reaches resources owned by the child
/// element instance, so the distinct callee would otherwise leak (run forever).
#[test]
fn early_multi_instance_completion_terminates_running_call_activity_callees() {
    let callee = ProcessBuilder::new("callee")
        .start_event("cs")
        .service_task("ct", "work")
        .end_event("ce")
        .connect("cs", "ct")
        .connect("ct", "ce")
        .build()
        .unwrap();
    // A parallel MI call activity whose completion condition fires as soon as ONE
    // child completes — leaving the others' callees still running to be cancelled.
    let def = ProcessBuilder::new("mi-call")
        .start_event("start")
        .call_activity("each", "callee")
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
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "mi-call",
            vars(&[(
                "items",
                Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
            )]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let jobs = engine.activate_jobs("work", "W", 10, 60_000, 0);
    assert_eq!(jobs.len(), 3, "three callee instances, one per loop item");
    fn live_callees(engine: &Engine, parent: Key) -> usize {
        engine
            .state()
            .instances
            .values()
            .filter(|i| {
                i.parent_process_instance_key == Some(parent)
                    && matches!(i.state, ProcessInstanceState::Active)
            })
            .count()
    }
    assert_eq!(
        live_callees(&engine, key),
        3,
        "all three callees are running"
    );

    // Completing one child satisfies `completionCondition` and ends the body
    // early — the other two callees must be terminated, not orphaned.
    let fired = engine
        .apply_command(Command::complete_job(jobs[0].key))
        .unwrap();
    assert!(
        fired
            .iter()
            .filter(|e| matches!(e, Event::ProcessInstanceTerminated { .. }))
            .count()
            >= 2,
        "the two still-running callees are terminated on early completion (#1170)"
    );
    assert_eq!(
        live_callees(&engine, key),
        0,
        "no callee process instance leaks past the early completion"
    );
    assert!(
        engine.instance(key).unwrap().multi_instances.is_empty(),
        "the loop's runtime record is cleared"
    );
}

#[test]
fn inline_call_activities_expands_a_call_into_an_embedded_subprocess() {
    let orchestrator = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "phase")
        .end_event("end")
        .connect("start", "c1")
        .connect("c1", "end")
        .build()
        .unwrap();
    let mut library = std::collections::BTreeMap::new();
    library.insert("phase".to_string(), phase_process("phase", "work"));

    let expanded = orchestrator.inline_call_activities(&library).unwrap();

    // The call activity is now a sub-process whose inner start is the
    // prefixed copy of the callee's start event.
    let c1 = expanded.element("c1").unwrap();
    match &c1.kind {
        ElementKind::SubProcess { start_event } => assert_eq!(start_event, "c1$pstart"),
        other => panic!("expected SubProcess, got {other:?}"),
    }
    // The callee's elements were spliced in, id-prefixed and parented to c1.
    let inner = expanded.element("c1$work").unwrap();
    assert_eq!(inner.parent.as_deref(), Some("c1"));
    match &inner.kind {
        ElementKind::ServiceTask { job_type, .. } => assert_eq!(job_type, "work"),
        other => panic!("expected ServiceTask, got {other:?}"),
    }
    // No CallActivity kind survives expansion.
    assert!(!expanded
        .elements
        .values()
        .any(|e| matches!(e.kind, ElementKind::CallActivity { .. })));
}

#[test]
fn an_expanded_call_activity_runs_to_completion_through_the_engine() {
    let orchestrator = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "phase")
        .end_event("end")
        .connect("start", "c1")
        .connect("c1", "end")
        .build()
        .unwrap();
    let mut library = std::collections::BTreeMap::new();
    library.insert("phase".to_string(), phase_process("phase", "work"));
    let expanded = orchestrator.inline_call_activities(&library).unwrap();

    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(expanded))
        .unwrap();
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();

    // The token enters the inlined sub-process and parks on the phase's job.
    assert!(!engine.is_completed(instance_key));
    assert_eq!(engine.pending_jobs().len(), 1);
    assert_eq!(engine.pending_jobs()[0].job_type, "work");

    // Completing it drains the sub-process and routes out to the orchestrator end.
    let events = complete_one(&mut engine, "work");
    assert!(events.iter().any(|e| matches!(
        e,
        Event::SequenceFlowTaken { from, to, .. } if from == "c1" && to == "end"
    )));
    assert!(engine.is_completed(instance_key));
}

#[test]
fn inline_call_activities_expands_nested_calls_with_unique_prefixes() {
    // orch -> c1(callee=middle); middle -> m(callee=leaf); leaf -> work.
    let orchestrator = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "middle")
        .end_event("end")
        .connect("start", "c1")
        .connect("c1", "end")
        .build()
        .unwrap();
    let middle = ProcessBuilder::new("middle")
        .start_event("pstart")
        .call_activity("m", "leaf")
        .end_event("pend")
        .connect("pstart", "m")
        .connect("m", "pend")
        .build()
        .unwrap();
    let mut library = std::collections::BTreeMap::new();
    library.insert("middle".to_string(), middle);
    library.insert("leaf".to_string(), phase_process("leaf", "work"));

    let expanded = orchestrator.inline_call_activities(&library).unwrap();

    // The leaf's job nests two prefixes deep and is parented to the inner call.
    let leaf_work = expanded.element("c1$m$work").unwrap();
    assert_eq!(leaf_work.parent.as_deref(), Some("c1$m"));
    // Both call activities became sub-processes; none remain as calls.
    assert!(!expanded
        .elements
        .values()
        .any(|e| matches!(e.kind, ElementKind::CallActivity { .. })));
}

#[test]
fn inline_call_activities_rejects_unknown_and_cyclic_callees() {
    let orchestrator = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "missing")
        .end_event("end")
        .connect("start", "c1")
        .connect("c1", "end")
        .build()
        .unwrap();
    let empty = std::collections::BTreeMap::new();
    assert!(orchestrator
        .inline_call_activities(&empty)
        .unwrap_err()
        .contains("unknown process 'missing'"));

    // A self-recursive callee is rejected rather than expanded forever.
    let recursive = ProcessBuilder::new("loop")
        .start_event("start")
        .call_activity("again", "loop")
        .end_event("end")
        .connect("start", "again")
        .connect("again", "end")
        .build()
        .unwrap();
    let mut library = std::collections::BTreeMap::new();
    library.insert("loop".to_string(), recursive.clone());
    assert!(recursive
        .inline_call_activities(&library)
        .unwrap_err()
        .contains("cycle"));
}

// zeebe-cells: element:CallActivity
#[test]
fn a_call_activity_spawns_a_distinct_child_process_instance_with_parent_linkage() {
    // Native execution (Zeebe parity): a call activity does NOT inline the
    // callee — it spawns a distinct child process instance linked back to the
    // calling instance and its call-activity element instance.
    let mut engine = deploy_native_call(Default::default(), phase_process("phase", "work"));
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    // The call-activity element instance the child links back to.
    let call_eik = created
        .iter()
        .find_map(|e| match e {
            Event::ElementActivated {
                element_instance_key,
                element_id,
                ..
            } if element_id == "c1" => Some(*element_instance_key),
            _ => None,
        })
        .expect("c1 activated");

    // A second, distinct process instance was created for the callee, carrying
    // the parent linkage (C8 parentProcessInstanceKey / parentElementInstanceKey).
    let (child_key, ppik, peik) = created
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                parent_process_instance_key,
                parent_element_instance_key,
                ..
            } if process_id == "phase" => Some((
                *instance_key,
                *parent_process_instance_key,
                *parent_element_instance_key,
            )),
            _ => None,
        })
        .expect("a child instance of 'phase' was created");
    assert_ne!(child_key, parent_key, "child is a distinct instance");
    assert_eq!(ppik, Some(parent_key));
    assert_eq!(peik, Some(call_eik));

    // Both instances are live; the parent's call-activity token is parked on the
    // child, and the child parks on its own (instance-scoped) job.
    assert!(!engine.is_completed(parent_key));
    assert!(!engine.is_completed(child_key));
    assert_eq!(engine.pending_jobs().len(), 1);
    assert_eq!(engine.pending_jobs()[0].instance_key, child_key);
    assert_eq!(
        engine
            .instance(child_key)
            .unwrap()
            .parent_process_instance_key,
        Some(parent_key)
    );

    // Completing the child's job runs it to its (none) end; the parent's
    // call-activity token then completes and routes out to the orchestrator end.
    let events = complete_one(&mut engine, "work");
    assert!(events.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceCompleted { instance_key } if *instance_key == child_key
    )));
    assert!(events.iter().any(|e| matches!(
        e,
        Event::SequenceFlowTaken { from, to, .. } if from == "c1" && to == "end"
    )));
    assert!(engine.is_completed(child_key));
    assert!(engine.is_completed(parent_key));
}

#[test]
fn cancelling_a_call_activity_parent_cancels_its_child() {
    let mut engine = deploy_native_call(Default::default(), phase_process("phase", "work"));
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    let child_key = engine
        .pending_jobs()
        .first()
        .expect("child parked on its job")
        .instance_key;
    assert_ne!(child_key, parent_key);

    let cancel = engine
        .apply_command(Command::cancel_instance(parent_key))
        .unwrap();
    // Cancelling the parent cascades to the in-flight child (Zeebe parity).
    assert!(cancel.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceTerminated { instance_key, .. } if *instance_key == parent_key
    )));
    assert!(cancel.iter().any(|e| matches!(
        e,
        Event::ProcessInstanceTerminated { instance_key, .. } if *instance_key == child_key
    )));
    assert_eq!(
        engine.instance(parent_key).unwrap().state,
        crate::state::ProcessInstanceState::Terminated
    );
    assert_eq!(
        engine.instance(child_key).unwrap().state,
        crate::state::ProcessInstanceState::Terminated
    );
    // The child's job was cancelled with it — no activatable jobs remain.
    assert!(engine.pending_jobs().is_empty());
}

#[test]
fn a_call_activity_propagates_variables_via_io_mappings_across_isolated_scopes() {
    // The callee is a pass-through (pstart -> pend) so it completes on its seed
    // variables, letting us observe both directions of the mapping in one command.
    // Both Zeebe propagation flags are OFF here, so the *only* channel across the
    // isolated scopes is the ioMapping (the parity defaults are exercised by the
    // `call_activity_*propagate*` tests).
    let child = ProcessBuilder::new("phase")
        .start_event("pstart")
        .end_event("pend")
        .connect("pstart", "pend")
        .build()
        .unwrap();
    let io = crate::model::IoMapping {
        inputs: vec![crate::model::Mapping {
            source: "=orderId".to_string(),
            target: "childOrder".to_string(),
        }],
        outputs: vec![crate::model::Mapping {
            source: "=childOrder".to_string(),
            target: "parentEcho".to_string(),
        }],
    };
    let mut engine = deploy_native_call_with_propagation(io, child, false, false);

    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("orderId", Value::Int(42))]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    // The child is seeded ONLY through the input mapping (isolated scope): it
    // sees `childOrder`, not the parent's other variable `orderId`.
    let child_seed = created
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated {
                process_id,
                variables,
                ..
            } if process_id == "phase" => Some(variables.clone()),
            _ => None,
        })
        .expect("child created");
    assert_eq!(child_seed.get("childOrder"), Some(&Value::Int(42)));
    assert!(
        !child_seed.contains_key("orderId"),
        "parent variables must not leak into the child's isolated scope"
    );

    // The whole orchestration ran to completion; the output mapping projected the
    // child's variable back into the parent as `parentEcho`. The child's own
    // `childOrder` did not leak wholesale into the parent.
    assert!(engine.is_completed(parent_key));
    assert!(created.iter().any(|e| matches!(
        e,
        Event::VariablesUpdated { instance_key, variables }
            if *instance_key == parent_key && variables.get("parentEcho") == Some(&Value::Int(42))
    )));
    assert!(
        !created.iter().any(|e| matches!(
            e,
            Event::VariablesUpdated { instance_key, variables }
                if *instance_key == parent_key && variables.contains_key("childOrder")
        )),
        "only the mapped output crosses back, not the child's raw scope"
    );
}

#[test]
fn call_activity_default_propagates_all_parent_and_child_variables() {
    // Zeebe default (both attributes absent ⇒ true), no ioMappings: all visible
    // parent variables cross into the child, and all of the child's final
    // variables merge back into the parent (child wins on a collision).
    let mut engine =
        deploy_native_call_with_propagation(Default::default(), propagating_child(), true, true);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[
                ("orderId", Value::Int(42)),
                ("shared", Value::Str("parent".into())),
            ]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    // Parent → child: the whole visible parent scope crossed into the child.
    let seed = child_seed_of(&created);
    assert_eq!(seed.get("orderId"), Some(&Value::Int(42)));
    assert_eq!(seed.get("shared"), Some(&Value::Str("parent".into())));

    // Child → parent: the child's fresh variable crossed back, and the shared
    // collision resolved to the child's value.
    assert!(engine.is_completed(parent_key));
    assert_eq!(
        parent_var_after(&created, parent_key, "childOnly"),
        Some(&Value::Int(99))
    );
    assert_eq!(
        parent_var_after(&created, parent_key, "shared"),
        Some(&Value::Str("child".into())),
        "child wins on a merge-back name collision"
    );
}

#[test]
fn call_activity_propagate_all_parent_false_copies_only_input_mapping_results() {
    // propagateAllParentVariables="false": only the call activity's local
    // variables — its input-mapping results — cross into the child. The child
    // variables still merge back (propagateAllChildVariables defaults true).
    let io = crate::model::IoMapping {
        inputs: vec![crate::model::Mapping {
            source: "=orderId".to_string(),
            target: "childOrder".to_string(),
        }],
        outputs: Vec::new(),
    };
    let mut engine = deploy_native_call_with_propagation(io, propagating_child(), false, true);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[
                ("orderId", Value::Int(42)),
                ("shared", Value::Str("parent".into())),
            ]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    // Only the input mapping seeded the child; the parent's other variables did
    // not cross.
    let seed = child_seed_of(&created);
    assert_eq!(seed.get("childOrder"), Some(&Value::Int(42)));
    assert!(
        !seed.contains_key("orderId") && !seed.contains_key("shared"),
        "with propagateAllParentVariables=false only input-mapping results cross"
    );

    // Child → parent still merges (default true): the child's fresh variable and
    // its own (mapping-seeded) childOrder cross back.
    assert!(engine.is_completed(parent_key));
    assert_eq!(
        parent_var_after(&created, parent_key, "childOnly"),
        Some(&Value::Int(99))
    );
}

#[test]
fn call_activity_input_mappings_create_local_variables_on_the_call_activity_scope() {
    // Zeebe parity (#1536): a call activity's input mappings are first written as
    // variables LOCAL to the call activity's element instance (`VARIABLE CREATED`,
    // scope = the call activity), and only then copied into the child process.
    let io = crate::model::IoMapping {
        inputs: vec![crate::model::Mapping {
            source: "=orderId".to_string(),
            target: "childOrder".to_string(),
        }],
        outputs: Vec::new(),
    };
    let mut engine = deploy_native_call_with_propagation(io, propagating_child(), false, true);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("orderId", Value::Int(42))]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    let call_eik = created
        .iter()
        .find_map(|e| match e {
            Event::ElementActivated {
                instance_key,
                element_instance_key,
                element_id,
                ..
            } if *instance_key == parent_key && element_id == "c1" => Some(*element_instance_key),
            _ => None,
        })
        .expect("call activity activated");
    let local_pos = created
        .iter()
        .position(|e| {
            matches!(
                e,
                Event::ScopedVariablesUpdated { instance_key, scope_key, variables }
                    if *instance_key == parent_key
                        && *scope_key == call_eik
                        && variables.get("childOrder") == Some(&Value::Int(42))
            )
        })
        .expect("input mapping must create a local variable on the call activity scope");
    let child_pos = created
        .iter()
        .position(|e| {
            matches!(e, Event::ProcessInstanceCreated { process_id, .. } if process_id == "phase")
        })
        .expect("child created");
    assert!(
        local_pos < child_pos,
        "the local variable is created before the child process instance"
    );
    assert!(engine.is_completed(parent_key));
}

#[test]
fn call_activity_with_output_mappings_merges_child_variables_locally() {
    // Zeebe parity (#1536): with output mappings declared, the finished child's
    // variables are merged LOCAL to the call activity (`mergeLocalDocument`) and
    // only the output mappings reach the flow scope.
    let io = crate::model::IoMapping {
        inputs: Vec::new(),
        outputs: vec![crate::model::Mapping {
            source: "=childOnly".to_string(),
            target: "echo".to_string(),
        }],
    };
    let mut engine = deploy_native_call_with_propagation(io, propagating_child(), true, true);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("shared", Value::Str("parent".into()))]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    assert!(engine.is_completed(parent_key));
    assert_eq!(
        parent_var_after(&created, parent_key, "echo"),
        Some(&Value::Int(99))
    );
    assert_eq!(parent_var_after(&created, parent_key, "childOnly"), None);
    assert!(created.iter().any(|e| matches!(
        e,
        Event::ScopedVariablesUpdated { instance_key, variables, .. }
            if *instance_key == parent_key && variables.get("childOnly") == Some(&Value::Int(99))
    )));
}

#[test]
fn call_activity_propagate_all_child_false_without_output_mappings_copies_nothing_back() {
    // propagateAllChildVariables="false" with no output mappings: nothing crosses
    // back. Parent → child still copies all visible variables (default true).
    let mut engine =
        deploy_native_call_with_propagation(Default::default(), propagating_child(), true, false);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[
                ("orderId", Value::Int(42)),
                ("shared", Value::Str("parent".into())),
            ]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    // Parent → child copied everything.
    let seed = child_seed_of(&created);
    assert_eq!(seed.get("orderId"), Some(&Value::Int(42)));

    // Child → parent copied nothing: the child's fresh variable never appears in
    // the parent, and the shared collision left the parent's value intact.
    assert!(engine.is_completed(parent_key));
    assert_eq!(
        parent_var_after(&created, parent_key, "childOnly"),
        None,
        "no child variable crosses back with propagateAllChildVariables=false and no output mappings"
    );
    assert!(
        !created.iter().any(|e| matches!(
            e,
            Event::VariablesUpdated { instance_key, variables }
                if *instance_key == parent_key
                    && variables.get("shared") == Some(&Value::Str("child".into()))
        )),
        "the child's overwrite of the shared variable must not cross back"
    );
}

#[test]
fn call_activity_propagate_all_child_skips_unchanged_parent_variables() {
    // #1537: propagateAllChildVariables copies the child's whole scope back,
    // including the parent variables it received on the way in. Zeebe's
    // `VariableBehavior` writes nothing for a value equal to the one the parent
    // already holds, so only the genuinely changed/new variables may cross back.
    let mut engine =
        deploy_native_call_with_propagation(Default::default(), propagating_child(), true, true);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[
                ("orderId", Value::Int(42)),
                ("shared", Value::Str("parent".into())),
            ]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    assert!(engine.is_completed(parent_key));
    let writes: Vec<&BTreeMap<String, Value>> = created
        .iter()
        .filter_map(|e| match e {
            Event::VariablesUpdated {
                instance_key,
                variables,
            }
            | Event::ScopedVariablesUpdated {
                instance_key,
                variables,
                ..
            } if *instance_key == parent_key => Some(variables),
            _ => None,
        })
        .collect();
    assert!(
        writes.iter().all(|v| !v.contains_key("orderId")),
        "the unchanged orderId must not be rewritten to the parent: {writes:?}"
    );
    assert!(
        writes
            .iter()
            .any(|v| v.get("childOnly") == Some(&Value::Int(99))),
        "the child's new variable still crosses back: {writes:?}"
    );
    assert!(
        writes
            .iter()
            .any(|v| v.get("shared") == Some(&Value::Str("child".into()))),
        "the child's changed variable still crosses back: {writes:?}"
    );
}

#[test]
fn call_activity_propagate_all_child_false_still_applies_output_mappings() {
    // propagateAllChildVariables="false" but WITH an output mapping: only the
    // mapped output crosses back (output mappings always apply), the child's raw
    // scope does not.
    let io = crate::model::IoMapping {
        inputs: Vec::new(),
        outputs: vec![crate::model::Mapping {
            source: "=childOnly".to_string(),
            target: "echoed".to_string(),
        }],
    };
    let mut engine = deploy_native_call_with_propagation(io, propagating_child(), true, false);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("orderId", Value::Int(42))]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    assert!(engine.is_completed(parent_key));
    // The output mapping projected childOnly into the parent as `echoed`…
    assert_eq!(
        parent_var_after(&created, parent_key, "echoed"),
        Some(&Value::Int(99))
    );
    // …but the child's raw variable did not cross back wholesale.
    assert!(
        !created.iter().any(|e| matches!(
            e,
            Event::VariablesUpdated { instance_key, variables }
                if *instance_key == parent_key && variables.contains_key("childOnly")
        )),
        "with propagateAllChildVariables=false only the mapped output crosses back"
    );
}

/// #2109 (fuzz signature ff0901cc0573): a call-activity output mapping whose
/// source names a variable the child never set resolves through the call
/// activity's own scope chain (Zeebe `applyOutputMappings` evaluates in the
/// call activity's element-instance scope with the child's variables layered
/// on top), not to `null` against the child document alone.
#[test]
fn call_activity_output_mapping_falls_back_to_call_activity_scope_chain() {
    let io = crate::model::IoMapping {
        inputs: Vec::new(),
        outputs: vec![
            crate::model::Mapping {
                source: "=result".to_string(),
                target: "o19".to_string(),
            },
            crate::model::Mapping {
                source: "=childOnly".to_string(),
                target: "echoed".to_string(),
            },
        ],
    };
    // Neither direction propagates wholesale, so the child never holds `result`.
    let mut engine = deploy_native_call_with_propagation(io, propagating_child(), false, false);
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[
                ("orderId", Value::Int(42)),
                ("result", Value::Int(96)),
                // Same name as the child's binding: the child (99) must win.
                ("childOnly", Value::Int(7)),
            ]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");

    assert!(engine.is_completed(parent_key));
    assert_eq!(
        parent_var_after(&created, parent_key, "o19"),
        Some(&Value::Int(96)),
        "an unresolved child name falls through to the call activity's scope chain"
    );
    // The child's variables shadow the parent's same-named binding (7).
    assert_eq!(
        parent_var_after(&created, parent_key, "echoed"),
        Some(&Value::Int(99)),
        "the child's binding must take precedence over the parent's"
    );
}

#[test]
fn call_activity_input_mapping_failure_raises_io_mapping_and_respawns_on_resolve() {
    // #946 item 1 (call-activity input): an input `zeebe:ioMapping` on a call
    // activity that fails to evaluate must raise `IO_MAPPING_ERROR` (NOT
    // `ExpressionEvaluation`) and PARK the call activity without spawning the
    // child — not skip straight to `Complete`. Resolution re-drives the *spawn*
    // (`CallActivitySpawn`): the now-fixed input mapping is re-applied and the
    // child process is created, running the orchestration to completion.
    let child = ProcessBuilder::new("phase")
        .start_event("pstart")
        .end_event("pend")
        .connect("pstart", "pend")
        .build()
        .unwrap();
    let io = crate::model::IoMapping {
        inputs: vec![crate::model::Mapping {
            source: "=assert(orderId, orderId instance of number) + 1".to_string(),
            target: "childOrder".to_string(),
        }],
        outputs: Vec::new(),
    };
    let mut engine = deploy_native_call(io, child);
    let parent = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("orderId", Value::Str("oops".into()))]),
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
        Some(state::IoMappingRedrive::CallActivitySpawn),
        "a call-activity input failure re-drives the child spawn, not a generic complete",
    );
    assert_eq!(active[0].element_id, "c1");
    assert!(
        !engine.is_completed(parent),
        "parked before the child spawns"
    );
    // No child process instance was created.
    assert_eq!(
        engine.state().instances.len(),
        1,
        "no child spawned while the input mapping is unresolved"
    );
    let incident_key = engine.incidents()[0].key;

    // Fix `orderId` and resolve: the spawn re-drives, the child is created and
    // (being a pass-through) completes, and the orchestration finishes.
    engine
        .apply_command(Command::set_variables(
            parent,
            BTreeMap::from([("orderId".to_string(), Value::Int(41))]),
        ))
        .unwrap();
    engine
        .apply_command(Command::resolve_incident(incident_key))
        .unwrap();
    assert!(engine.instance(parent).unwrap().incidents.is_empty());
    assert!(
        engine.is_completed(parent),
        "the orchestration completes once the child spawns and finishes"
    );
    assert_eq!(
        engine.state().instances.len(),
        2,
        "the child process instance was spawned on resolution"
    );
}

#[test]
fn call_activity_output_mapping_failure_preserves_child_context_on_redrive() {
    // #946 item 3 (call-activity output): an output `zeebe:ioMapping` on a call
    // activity that fails must raise `IO_MAPPING_ERROR`, hold the call activity in
    // COMPLETING, and — critically — *preserve the completed child's variables* on
    // the incident so the re-drive re-projects them (`CallActivityCompletion`).
    // The old generic `Complete` re-drive neither carried the child result nor
    // called `complete_call_activity`, silently dropping the callee context.
    let child = ProcessBuilder::new("phase")
        .start_event("pstart")
        .end_event("pend")
        .connect("pstart", "pend")
        .build()
        .unwrap();
    let io = crate::model::IoMapping {
        inputs: vec![crate::model::Mapping {
            source: "=tag".to_string(),
            target: "childTag".to_string(),
        }],
        outputs: vec![crate::model::Mapping {
            // `childTag` is a string; `string + 1` is a FEEL type error.
            source: "=assert(childTag, childTag instance of number) + 1".to_string(),
            target: "echoed".to_string(),
        }],
    };
    let mut engine = deploy_native_call(io, child);
    let parent = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("tag", Value::Str("gamma".into()))]),
        ))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();

    let active = engine.active_incidents();
    assert_eq!(active.len(), 1, "expected one active incident: {active:?}");
    assert_eq!(active[0].kind, state::IncidentKind::IoMapping);
    assert_eq!(active[0].element_id, "c1");
    assert!(
        !engine.is_completed(parent),
        "must not complete while the output mapping is unresolved"
    );
    // The completed child's variables are preserved on the incident's re-drive
    // descriptor so completion can be retried against them after the gone child.
    match &active[0].redrive {
        Some(state::IoMappingRedrive::CallActivityCompletion { child_variables }) => {
            assert_eq!(
                child_variables.get("childTag"),
                Some(&Value::Str("gamma".into())),
                "the callee result is captured on the incident for the re-drive"
            );
        }
        other => panic!("expected CallActivityCompletion redrive, got {other:?}"),
    }
}

/// Cancelling a call-activity parent reaps a child an operator suspended:
/// suspension pauses the child, it does not detach it from its parent.
#[test]
fn cancelling_a_call_activity_parent_cancels_its_suspended_child() {
    let mut engine = deploy_native_call(Default::default(), phase_process("phase", "work"));
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    let child_key = engine.pending_jobs()[0].instance_key;
    engine
        .apply_command(Command::suspend_instance(child_key))
        .unwrap();
    engine
        .apply_command(Command::cancel_instance(parent_key))
        .unwrap();
    assert_eq!(
        engine.instance(child_key).unwrap().state,
        crate::state::ProcessInstanceState::Terminated,
        "a suspended child must not outlive its cancelled parent"
    );
}

/// Terminating a call activity by modification reaps its suspended child.
#[test]
fn terminating_a_call_activity_terminates_its_suspended_child() {
    let mut engine = deploy_native_call(Default::default(), phase_process("phase", "work"));
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    let child_key = engine.pending_jobs()[0].instance_key;
    engine
        .apply_command(Command::suspend_instance(child_key))
        .unwrap();
    engine
        .apply_command(Command::ModifyInstance {
            instance_key: parent_key,
            activate_instructions: vec![],
            terminate_instructions: vec![],
            terminate_element_ids: vec!["c1".into()],
            move_instructions: vec![],
        })
        .unwrap();
    assert_eq!(
        engine.instance(child_key).unwrap().state,
        crate::state::ProcessInstanceState::Terminated,
        "a suspended child must not outlive its terminated call activity"
    );
}

/// #1536 review: the call activity's input-local variable scope must hang off
/// the call activity's real enclosing scope — the scope its activation is
/// planned in — even though that activation is not yet applied when the input
/// locals are journaled. Asserts the class invariant for every live call
/// activity that carries child processes: its variable-scope parent equals its
/// flow scope.
fn assert_call_scopes_hang_off_their_flow_scope(engine: &Engine, parent_key: Key) {
    let inst = engine
        .state
        .instances
        .get(&parent_key)
        .expect("parent live");
    let call_eiks: Vec<Key> = engine
        .state
        .instances
        .values()
        .filter(|i| i.parent_process_instance_key == Some(parent_key))
        .filter_map(|i| i.parent_element_instance_key)
        .collect();
    assert!(!call_eiks.is_empty(), "a child process is running");
    for call_eik in call_eiks {
        let flow_scope = inst.scopes.get(&call_eik).copied().unwrap_or(0);
        assert_eq!(
            inst.scope_parents.get(&call_eik).copied(),
            Some(flow_scope),
            "call activity {call_eik}'s variable scope must hang off its flow scope"
        );
    }
}

fn parked_callee() -> ProcessDefinition {
    ProcessBuilder::new("callee")
        .start_event("cs")
        .service_task("cw", "callee-work")
        .end_event("ce")
        .connect("cs", "cw")
        .connect("cw", "ce")
        .build()
        .unwrap()
}

fn input_io(source: &str, target: &str) -> crate::model::IoMapping {
    crate::model::IoMapping {
        inputs: vec![crate::model::Mapping {
            source: source.to_string(),
            target: target.to_string(),
        }],
        outputs: Vec::new(),
    }
}

#[test]
fn call_activity_input_locals_in_a_sub_process_keep_the_enclosing_scope() {
    let def = ProcessBuilder::new("orch")
        .start_event("start")
        .sub_process("sub", "sub_start")
        .with_io("sub", input_io("=5", "subLocal"))
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .call_activity("c1", "callee")
        .contained_in("c1", "sub")
        .with_io("c1", input_io("=subLocal", "fromSub"))
        .end_event("sub_end")
        .contained_in("sub_end", "sub")
        .end_event("done")
        .connect("start", "sub")
        .connect("sub_start", "c1")
        .connect("c1", "sub_end")
        .connect("sub", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(parked_callee()))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    assert_call_scopes_hang_off_their_flow_scope(&engine, parent_key);
}

#[test]
fn multi_instance_call_activity_input_locals_keep_the_body_scope() {
    let def = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("each", "callee")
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
        .with_io("each", input_io("=item", "fromItem"))
        .end_event("done")
        .connect("start", "each")
        .connect("each", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(parked_callee()))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    assert_call_scopes_hang_off_their_flow_scope(&engine, parent_key);
    // The per-child `item` binding is still readable by the callee seed.
    let jobs = engine.activate_jobs("callee-work", "W", 10, 60_000, 0);
    let mut seeded: Vec<_> = jobs
        .iter()
        .map(|j| j.variables.get("fromItem").cloned())
        .collect();
    seeded.sort_by_key(|v| format!("{v:?}"));
    assert_eq!(seeded, vec![Some(Value::Int(1)), Some(Value::Int(2))]);
}

#[test]
fn call_activity_spawn_retry_applies_input_mappings_exactly_once() {
    // An undeployed callee parks a spawn incident; the retry must not evaluate
    // `n := n + 1` against the first attempt's own result (1 -> 2, never 3).
    let def = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "callee")
        .with_io("c1", input_io("=n + 1", "n"))
        .end_event("done")
        .connect("start", "c1")
        .connect("c1", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("n", Value::Int(1))]),
        ))
        .unwrap();
    let active = engine.active_incidents();
    assert_eq!(active.len(), 1);
    let incident_key = active[0].key;
    engine
        .apply_command(Command::DeployProcess(parked_callee()))
        .unwrap();
    engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    let jobs = engine.activate_jobs("callee-work", "W", 10, 60_000, 0);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].variables.get("n"), Some(&Value::Int(2)));
}

#[test]
fn call_activity_spawn_retry_callee_expression_ignores_input_locals() {
    // The input mapping writes `callee`; on retry the `=callee` expression must
    // still resolve against the pre-input view, as on the first attempt.
    let def = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "=callee")
        .with_io("c1", input_io("=\"WRONG\"", "callee"))
        .end_event("done")
        .connect("start", "c1")
        .connect("c1", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("callee", Value::Str("callee".into()))]),
        ))
        .unwrap();
    let incident_key = engine.active_incidents()[0].key;
    engine
        .apply_command(Command::DeployProcess(parked_callee()))
        .unwrap();
    engine
        .apply_command(Command::ResolveIncident { incident_key })
        .unwrap();
    assert!(engine.active_incidents().is_empty());
    assert_eq!(
        engine
            .activate_jobs("callee-work", "W", 10, 60_000, 0)
            .len(),
        1
    );
}

/// Deploys `orch`: start -> c1 (call "callee", output `echo := x`) -> wait
/// (service task "after") -> done, and drives the callee to completion.
fn run_output_mapped_call_to_downstream_wait(
    parent_vars: &[(&str, Value)],
    child_result: &[(&str, Value)],
) -> (Engine, Key, Key, Vec<Event>) {
    let def = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "callee")
        .with_io(
            "c1",
            crate::model::IoMapping {
                inputs: Vec::new(),
                outputs: vec![crate::model::Mapping {
                    source: "=x".to_string(),
                    target: "echo".to_string(),
                }],
            },
        )
        .service_task("wait", "after")
        .end_event("done")
        .connect("start", "c1")
        .connect("c1", "wait")
        .connect("wait", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(parked_callee()))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with("orch", vars(parent_vars)))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    let call_eik = engine
        .state
        .instances
        .values()
        .find(|i| i.parent_process_instance_key == Some(parent_key))
        .and_then(|i| i.parent_element_instance_key)
        .expect("child running");
    let jobs = engine.activate_jobs("callee-work", "W", 10, 60_000, 0);
    let completed = engine
        .apply_command(Command::complete_job_with_result(
            jobs[0].key,
            vars(child_result),
            Default::default(),
        ))
        .unwrap();
    (engine, parent_key, call_eik, completed)
}

#[test]
fn call_activity_local_merge_compares_against_the_call_scope_only() {
    // Parent `x = 1`, no input for `x`, child returns `x = 1`: the call activity
    // has no LOCAL `x`, so `mergeLocalDocument` still creates it locally.
    let (_engine, parent_key, call_eik, completed) =
        run_output_mapped_call_to_downstream_wait(&[("x", Value::Int(1))], &[("x", Value::Int(1))]);
    assert!(
        completed.iter().any(|e| matches!(
            e,
            Event::ScopedVariablesUpdated { instance_key, scope_key, variables }
                if *instance_key == parent_key
                    && *scope_key == call_eik
                    && variables.get("x") == Some(&Value::Int(1))
        )),
        "the child's x is merged local to the call activity"
    );
}

#[test]
fn call_activity_local_merge_precedes_completion_and_leaves_no_scope_behind() {
    let (mut engine, parent_key, call_eik, completed) =
        run_output_mapped_call_to_downstream_wait(&[], &[("x", Value::Int(7))]);
    let merge = completed
        .iter()
        .position(|e| {
            matches!(e, Event::ScopedVariablesUpdated { scope_key, .. } if *scope_key == call_eik)
        })
        .expect("local merge journaled");
    let done = completed
        .iter()
        .position(|e| {
            matches!(e, Event::ElementCompleted { element_instance_key, .. }
                if *element_instance_key == call_eik)
        })
        .expect("call activity completed");
    assert!(merge < done, "the local merge precedes the completion");
    let inst = engine
        .state
        .instances
        .get(&parent_key)
        .expect("parked on wait");
    assert!(!inst.scope_variables.contains_key(&call_eik));
    assert!(!inst.scope_parents.contains_key(&call_eik));
    assert_eq!(
        engine.activate_jobs("after", "W", 10, 60_000, 0)[0]
            .variables
            .get("echo"),
        Some(&Value::Int(7))
    );
}

/// PR #1727 review: a call-activity input mapping targeting the reserved
/// multi-instance `loopCounter` must not clobber it on the call activity's
/// local scope — `complete_mi_child` reads that scope for `outputElement`.
#[test]
fn multi_instance_call_activity_input_cannot_clobber_loop_counter() {
    let callee = ProcessBuilder::new("callee")
        .start_event("cs")
        .end_event("ce")
        .connect("cs", "ce")
        .build()
        .unwrap();
    let def = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity_with_propagation("each", "callee", true, false)
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: None,
                output_collection: Some("results".to_string()),
                output_element: Some("=loopCounter".to_string()),
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: false,
            },
        )
        .with_io("each", input_io("=loopCounter + 100", "loopCounter"))
        .service_task("sink", "sink-work")
        .end_event("done")
        .connect("start", "each")
        .connect("each", "sink")
        .connect("sink", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("items", Value::List(vec![Value::Int(7), Value::Int(8)]))]),
        ))
        .unwrap();
    let key = parent_key_of(&created, "orch");
    assert_eq!(
        engine.instance(key).unwrap().variables.get("results"),
        Some(&Value::List(vec![Value::Int(1), Value::Int(2)])),
        "the reserved loopCounter survives a user input mapping targeting it"
    );
}

/// `leaf`: start -> leaf_work(svc "leaf-job") -> end, and `orch`: start ->
/// c1(call "leaf") -> done. Every `orch` instance owns one resident child.
fn deploy_orch_calling_leaf(engine: &mut Engine) {
    let leaf = ProcessBuilder::new("leaf")
        .start_event("ls")
        .service_task("leaf_work", "leaf-job")
        .end_event("le")
        .connect("ls", "leaf_work")
        .connect("leaf_work", "le")
        .build()
        .unwrap();
    let orch = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "leaf")
        .end_event("done")
        .connect("start", "c1")
        .connect("c1", "done")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(leaf)).unwrap();
    engine.apply_command(Command::DeployProcess(orch)).unwrap();
}

fn create_orch(engine: &mut Engine) -> Key {
    engine
        .apply_command(Command::create_instance("orch"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap()
}

fn child_of(engine: &Engine, parent: Key) -> Key {
    engine
        .state
        .instances
        .values()
        .find(|i| i.parent_process_instance_key == Some(parent))
        .expect("resident call-activity child")
        .key
}

// #1827: ending an instance must not cost O(resident instances). Every
// completion runs `cascade_cancel_children`; it used to filter the whole
// instance map for children of the ended instances, so job throughput fell as
// the backlog grew (739 jobs/s at a 110k backlog vs 1,838 at 30k in the SDK
// performance matrix). It must look up the ended parents' children instead.
#[test]
fn ending_a_call_activity_parent_does_not_scan_unrelated_instances() {
    let mut engine = Engine::new();
    deploy_orch_calling_leaf(&mut engine);
    for _ in 0..200 {
        create_orch(&mut engine);
    }
    assert_eq!(
        engine.state.instances.len(),
        400,
        "200 parents + 200 children"
    );

    engine.cascade_scan_count.set(0);
    // Completes one child, whose call activity then completes its parent: two
    // instances end, one of which (the parent) may own call-activity children.
    complete_one(&mut engine, "leaf-job");
    assert!(
        engine.cascade_scan_count.get() <= 2,
        "cascade examined {} instances to end one parent with 398 unrelated \
         instances resident: the per-completion cost grows with the backlog",
        engine.cascade_scan_count.get()
    );
}

// The parent -> children index the cascade reads is in-memory only, so it must
// be rebuilt on snapshot restore, or a cancelled parent would orphan its child.
#[cfg(feature = "serde")]
#[test]
fn cancel_cascades_to_the_child_after_a_snapshot_restore() {
    let mut engine = Engine::new();
    deploy_orch_calling_leaf(&mut engine);
    let parent = create_orch(&mut engine);
    let child = child_of(&engine, parent);

    let mut restored = Engine::from_snapshot(engine.snapshot());
    restored
        .apply_command(Command::cancel_instance(parent))
        .unwrap();
    assert_eq!(
        restored.state.instances[&child].state,
        ProcessInstanceState::Terminated,
        "child orphaned: the restored engine lost the parent -> child link"
    );
}

// A child lifted to cold storage and rehydrated must be re-linked to its parent.
#[test]
fn cancel_cascades_to_a_rehydrated_child() {
    let mut engine = Engine::new();
    deploy_orch_calling_leaf(&mut engine);
    let parent = create_orch(&mut engine);
    let child = child_of(&engine, parent);

    let cold = engine
        .snapshot_instance(child)
        .expect("active child spills");
    assert!(!engine.state.instances.contains_key(&child));
    engine.rehydrate_instance(cold);
    engine
        .apply_command(Command::cancel_instance(parent))
        .unwrap();
    assert_eq!(
        engine.state.instances[&child].state,
        ProcessInstanceState::Terminated
    );
}

// The index must not outlive the instances it describes: once every instance
// has completed and been evicted, nothing may remain in it.
#[test]
fn child_index_is_empty_after_completed_instances_are_evicted() {
    let mut engine = Engine::new();
    deploy_orch_calling_leaf(&mut engine);
    for _ in 0..20 {
        create_orch(&mut engine);
    }
    let jobs = engine.activate_jobs("leaf-job", "test-worker", 20, 60_000, 0);
    assert_eq!(jobs.len(), 20);
    for job in jobs {
        engine
            .apply_command(Command::complete_job(job.key))
            .unwrap();
    }
    assert_eq!(engine.evict_completed(), 40);
    assert!(engine.state.instances.is_empty());
    assert!(
        engine.state.children_by_parent.is_empty(),
        "leaked index entries: {:?}",
        engine.state.children_by_parent
    );
}

/// Deploys `orch` (one call activity into the parked `callee`), creates an
/// instance and cancels it, so a terminated parent + terminated child tree
/// remains resident. Returns (engine, parent key, child key, journal).
fn ended_call_activity_tree() -> (Engine, Key, Key, Vec<Event>) {
    let def = ProcessBuilder::new("orch")
        .start_event("start")
        .call_activity("c1", "callee")
        .end_event("done")
        .connect("start", "c1")
        .connect("c1", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    let mut journal = engine
        .apply_command(Command::DeployProcess(parked_callee()))
        .unwrap();
    journal.extend(engine.apply_command(Command::DeployProcess(def)).unwrap());
    let created = engine
        .apply_command(Command::create_instance("orch"))
        .unwrap();
    let parent = parent_key_of(&created, "orch");
    let child = parent_key_of(&created, "callee");
    assert_ne!(parent, child);
    journal.extend(created);
    journal.extend(
        engine
            .apply_command(Command::cancel_instance(parent))
            .unwrap(),
    );
    assert!(
        engine.instance(child).is_some(),
        "ended child stays resident"
    );
    (engine, parent, child, journal)
}

/// #1948 event-sourced deletion: the command journals the ended root, and
/// apply resolves its resident tree and removes the parent, the call-activity child and every
/// instance-scoped entity (jobs, incidents, timers, subscriptions, user
/// tasks) from engine state — so a snapshot taken afterwards, and an engine
/// restored from it, never carry the deleted history (no reseed resurrection),
/// and a full replay from genesis converges to the same state.
#[test]
fn delete_process_instance_history_removes_the_ended_tree_from_engine_state() {
    let (mut engine, parent, child, mut journal) = ended_call_activity_tree();
    let events = engine
        .apply_command(Command::DeleteProcessInstanceHistory {
            instance_key: parent,
        })
        .unwrap();
    assert_eq!(
        events,
        vec![Event::ProcessInstanceHistoryDeleted {
            instance_key: parent
        }]
    );
    journal.extend(events);
    for key in [parent, child] {
        assert!(engine.instance(key).is_none(), "{key} must leave state");
        assert!(!engine.state.jobs_by_instance.contains_key(&key));
        assert!(!engine.state.jobs.values().any(|j| j.instance_key == key));
        assert!(!engine
            .state
            .incidents
            .values()
            .any(|i| i.instance_key == key));
        assert!(!engine.state.timers.values().any(|t| t.instance_key == key));
        assert!(!engine
            .state
            .user_tasks
            .values()
            .any(|t| t.instance_key == key));
        assert!(!engine
            .state
            .message_subscriptions
            .values()
            .any(|s| s.instance_key == key));
        assert!(!engine.state.children_by_parent.contains_key(&key));
    }

    // Re-applying the deletion is an idempotent no-op on state.
    let again = engine
        .apply_command(Command::DeleteProcessInstanceHistory {
            instance_key: parent,
        })
        .unwrap();
    assert_eq!(
        again,
        vec![Event::ProcessInstanceHistoryDeleted {
            instance_key: parent
        }]
    );

    // Full replay from genesis converges to the same (deleted) state.
    let replayed = Engine::replay_partition(0, journal);
    for key in [parent, child] {
        assert!(replayed.instance(key).is_none(), "replay resurrected {key}");
    }
    assert_eq!(
        replayed.state.instances.keys().collect::<Vec<_>>(),
        engine.state.instances.keys().collect::<Vec<_>>()
    );
    assert_eq!(replayed.state.jobs.len(), engine.state.jobs.len());

    // Snapshot + restore (the reseed source) never carries the deleted tree.
    #[cfg(feature = "serde")]
    {
        let restored = Engine::from_snapshot(engine.snapshot());
        for key in [parent, child] {
            assert!(restored.instance(key).is_none(), "reseed resurrected {key}");
        }
    }
}

/// A snapshot taken BEFORE the deletion plus the journal tail that carries it
/// (the compacted-prefix recovery path) also converges: the tail's deletion
/// event removes the tree the snapshot still holds.
#[cfg(feature = "serde")]
#[test]
fn delete_process_instance_history_snapshot_plus_tail_converges() {
    let (mut engine, parent, child, _) = ended_call_activity_tree();
    let snap = engine.snapshot();
    let tail = engine
        .apply_command(Command::DeleteProcessInstanceHistory {
            instance_key: parent,
        })
        .unwrap();
    let mut restored = Engine::from_snapshot(snap);
    assert!(restored.instance(child).is_some());
    restored.apply_replayed_events(tail);
    for key in [parent, child] {
        assert!(restored.instance(key).is_none(), "tail replay kept {key}");
    }
}

/// Replica determinism (#1948): residency of ended instances is replica-local
/// (a follower evicts terminal shells at apply time, the leader only when its
/// exporter catches up), so two replicas can apply the same deletion with
/// different resident trees. They must still emit IDENTICAL events — a
/// residency-derived event would trip the Raft divergence fail-stop — and each
/// must remove whatever of the tree it still holds.
#[test]
fn delete_process_instance_history_events_do_not_depend_on_residency() {
    let (mut leader, parent, child, _) = ended_call_activity_tree();
    let (mut follower, parent_f, child_f, _) = ended_call_activity_tree();
    assert_eq!((parent, child), (parent_f, child_f));
    // Follower-side eviction schedules: the child alone, then nothing at all.
    let (mut evicted_all, _, _, _) = ended_call_activity_tree();
    evicted_all.evict_instances(&[child, parent]);
    assert!(evicted_all.instance(parent).is_none());
    follower.evict_instances(&[child]);
    assert!(follower.instance(child).is_none());
    let del = || Command::DeleteProcessInstanceHistory {
        instance_key: parent,
    };
    let a = leader.apply_command(del()).unwrap();
    let b = follower.apply_command(del()).unwrap();
    let c = evicted_all.apply_command(del()).unwrap();
    assert_eq!(a, b, "event must not depend on child residency");
    assert_eq!(a, c, "event must not depend on root residency");
    for engine in [&leader, &follower, &evicted_all] {
        for key in [parent, child] {
            assert!(engine.instance(key).is_none(), "{key} left resident");
        }
    }
}

/// Deploys `root` → call `mid` → call `leaf` (the leaf parks on a user task),
/// creates an instance and cancels it, so a three-level ended tree with a
/// retained user task on the leaf remains resident. Returns (engine, root,
/// mid, leaf).
fn ended_three_level_tree() -> (Engine, Key, Key, Key) {
    let leaf = ProcessBuilder::new("leaf")
        .start_event("ls")
        .user_task("ut")
        .end_event("le")
        .connect("ls", "ut")
        .connect("ut", "le")
        .build()
        .unwrap();
    let mid = ProcessBuilder::new("mid")
        .start_event("ms")
        .call_activity("mc", "leaf")
        .end_event("me")
        .connect("ms", "mc")
        .connect("mc", "me")
        .build()
        .unwrap();
    let root = ProcessBuilder::new("root")
        .start_event("rs")
        .call_activity("rc", "mid")
        .end_event("re")
        .connect("rs", "rc")
        .connect("rc", "re")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    for def in [leaf, mid, root] {
        engine.apply_command(Command::DeployProcess(def)).unwrap();
    }
    let created = engine
        .apply_command(Command::create_instance("root"))
        .unwrap();
    let root_key = parent_key_of(&created, "root");
    let mid_key = parent_key_of(&created, "mid");
    let leaf_key = parent_key_of(&created, "leaf");
    engine
        .apply_command(Command::cancel_instance(root_key))
        .unwrap();
    (engine, root_key, mid_key, leaf_key)
}

fn holds_any_state_for(engine: &Engine, key: Key) -> bool {
    engine.instance(key).is_some()
        || engine
            .state
            .user_tasks
            .values()
            .any(|t| t.instance_key == key)
        || engine.state.children_by_parent.contains_key(&key)
}

/// #1948 review: evicting an ended INTERMEDIATE instance must not strand its
/// ended grandchild (and the grandchild's retained user task) outside the
/// root's reachable tree — else deleting the root leaves that state behind
/// for a snapshot to reseed. Eviction closes over terminal descendants.
#[test]
fn evicting_an_ended_intermediate_takes_its_ended_descendants_along() {
    let (mut engine, root, mid, leaf) = ended_three_level_tree();
    assert!(engine
        .state
        .user_tasks
        .values()
        .any(|t| t.instance_key == leaf));
    assert!(engine.evict_instance(mid));
    for key in [mid, leaf] {
        assert!(!holds_any_state_for(&engine, key), "{key} stranded");
    }
    engine
        .apply_command(Command::DeleteProcessInstanceHistory { instance_key: root })
        .unwrap();
    for key in [root, mid, leaf] {
        assert!(
            !holds_any_state_for(&engine, key),
            "{key} survived deletion"
        );
    }
}

/// #1948 review: evicting an ended LEAF child drops its retained user tasks
/// with it (they were previously left behind, unreachable from the root).
/// Covers every eviction entry point, which share one removal pass.
#[test]
fn evicting_an_ended_child_drops_its_retained_user_tasks() {
    for entry in 0..3 {
        let (mut engine, root, mid, leaf) = ended_three_level_tree();
        match entry {
            0 => assert!(engine.evict_instance(leaf)),
            1 => assert_eq!(engine.evict_instances(&[leaf]), 1),
            _ => assert_eq!(engine.retire_instances(&[leaf]), vec![leaf]),
        }
        assert!(!holds_any_state_for(&engine, leaf), "entry {entry}");
        engine
            .apply_command(Command::DeleteProcessInstanceHistory { instance_key: root })
            .unwrap();
        for key in [root, mid, leaf] {
            assert!(!holds_any_state_for(&engine, key), "entry {entry}: {key}");
        }
    }
}

/// #1948 review: `retire_below` must honour `max_remove` across an ended
/// call-activity tree (no descendant closure past the budget): it reaps
/// leaf-first, one instance per call, retaining each parent until its
/// descendants are drained, and the drained tree leaves no state behind.
#[test]
fn retire_below_reaps_an_ended_tree_leaf_first_within_budget() {
    let (mut engine, root, mid, leaf) = ended_three_level_tree();
    let low_water = engine.retirement_low_water();
    assert_eq!(engine.retire_below(low_water, 1), vec![leaf]);
    assert!(engine.instance(mid).is_some() && engine.instance(root).is_some());
    assert_eq!(engine.retire_below(low_water, 1), vec![mid]);
    assert!(engine.instance(root).is_some());
    assert_eq!(engine.retire_below(low_water, 1), vec![root]);
    assert!(engine.retire_below(low_water, 1).is_empty());
    for key in [root, mid, leaf] {
        assert!(!holds_any_state_for(&engine, key), "{key} left behind");
    }
}

/// #4517 review: retiring a named ended root must honour `max_remove` across
/// its call-activity tree too: leaf-first, one instance per call, and the
/// root is reported deferred until its descendants are gone.
#[test]
fn retire_instances_leaf_first_reaps_a_named_tree_within_budget() {
    let (mut engine, root, mid, leaf) = ended_three_level_tree();
    let none = |_: Key| false;
    assert_eq!(
        engine.retire_instances_leaf_first_with(&[root], 1, &none),
        (vec![leaf], vec![root])
    );
    assert!(engine.instance(mid).is_some() && engine.instance(root).is_some());
    assert_eq!(
        engine.retire_instances_leaf_first_with(&[root], 1, &none),
        (vec![mid], vec![root])
    );
    assert_eq!(
        engine.retire_instances_leaf_first_with(&[root], 1, &none),
        (vec![root], vec![])
    );
    assert_eq!(
        engine.retire_instances_leaf_first_with(&[root], 1, &none),
        (vec![], vec![])
    );
    for key in [root, mid, leaf] {
        assert!(!holds_any_state_for(&engine, key), "{key} left behind");
    }
}

/// #1982 review — a MULTI-INSTANCE call-activity child's own `zeebe:output`
/// mapping (`result → o3`) propagates to the flow scope as each inner instance
/// completes, exactly like a service-task child, so a later sequential sibling
/// sees it. Unmapped callee variables (`extra`) are NOT exported: with output
/// mappings declared only the mappings cross back.
#[test]
fn multi_instance_call_activity_child_output_mapping_propagates_to_siblings() {
    let callee = ProcessBuilder::new("callee")
        .start_event("cs")
        .service_task("ct", "work")
        .end_event("ce")
        .connect("cs", "ct")
        .connect("ct", "ce")
        .build()
        .unwrap();
    let def = ProcessBuilder::new("mi-call-out")
        .start_event("start")
        .call_activity("each", "callee")
        .with_multi_instance(
            "each",
            crate::model::MultiInstance {
                input_collection: "=items".to_string(),
                input_element: Some("item".to_string()),
                output_collection: Some("results".to_string()),
                output_element: Some("=o3".to_string()),
                completion_condition: None,
                cancel_remaining_instances: true,
                sequential: true,
            },
        )
        .with_io(
            "each",
            crate::model::IoMapping {
                inputs: Vec::new(),
                outputs: vec![crate::model::Mapping {
                    source: "=result".to_string(),
                    target: "o3".to_string(),
                }],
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
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "mi-call-out",
            vars(&[("items", Value::List(vec![Value::Int(1), Value::Int(2)]))]),
        ))
        .unwrap();
    let key = created.iter().find_map(|e| e.instance_key()).unwrap();

    let first = engine.activate_jobs("work", "W", 10, 60_000, 0);
    assert_eq!(first.len(), 1, "sequential: one callee at a time");
    engine
        .apply_command(Command::complete_job_with(
            first[0].key,
            vars(&[("result", Value::Int(85)), ("extra", Value::Int(7))]),
        ))
        .unwrap();
    assert_eq!(
        engine.instance(key).unwrap().variables.get("o3"),
        Some(&Value::Int(85)),
        "the call-activity child's mapped output propagates to the process scope"
    );
    assert_eq!(
        engine.instance(key).unwrap().variables.get("extra"),
        None,
        "an unmapped callee variable must not be exported"
    );
    let second = engine.activate_jobs("work", "W", 10, 60_000, 0);
    assert_eq!(second.len(), 1, "the second callee is spawned");
    let evs = engine
        .apply_command(Command::complete_job_with(
            second[0].key,
            vars(&[("result", Value::Int(86))]),
        ))
        .unwrap();
    // The second child's mapping propagates as it completes (asserted on the
    // event stream; the body itself never re-applies the mapping, #1999).
    assert!(
        evs.iter().any(|e| matches!(
            e,
            crate::Event::VariablesUpdated { instance_key, variables }
                if *instance_key == key && variables.get("o3") == Some(&Value::Int(86))
        )),
        "the second call-activity child's mapped output propagates on completion"
    );
    let inst = engine.instance(key).unwrap();
    assert_eq!(
        inst.variables.get("results"),
        Some(&Value::List(vec![Value::Int(85), Value::Int(86)]))
    );
}

/// #2087 investigation pin: a call-activity child whose definition (and its
/// caller's) is redeployed while the child is parked on a job must still
/// complete through an exclusive gateway into a multi-incoming plain end event,
/// and release the parent. Does not reproduce the 0.0.28 wedge on `main`.
#[test]
fn call_activity_child_completes_at_merge_end_event_after_mid_flight_redeploy() {
    fn child(v: &str) -> crate::model::ProcessDefinition {
        ProcessBuilder::new("ic")
            .start_event("s")
            .service_task("work", format!("work-{v}"))
            .exclusive_gateway("gw")
            .service_task("esc", "esc-job")
            .service_task("rec", "rec-job")
            .end_event("ic_end")
            .connect("s", "work")
            .connect("work", "gw")
            .connect_default("gw", "esc")
            .connect_when("gw", "ic_end", "=true")
            .connect("esc", "rec")
            .connect("rec", "ic_end")
            .build()
            .unwrap()
    }
    let parent = ProcessBuilder::new("feature")
        .start_event("start")
        .call_activity("implement", "ic")
        .service_task("after", "after-job")
        .end_event("end")
        .connect("start", "implement")
        .connect("implement", "after")
        .connect("after", "end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(child("a")))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(parent.clone()))
        .unwrap();
    engine
        .apply_command(Command::create_instance("feature"))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(child("b")))
        .unwrap();
    engine
        .apply_command(Command::DeployProcess(parent))
        .unwrap();
    complete_one(&mut engine, "work-a");
    assert!(engine
        .pending_jobs()
        .iter()
        .any(|j| j.job_type == "after-job"));
}

/// #2087 safety net: a journal whose child completion cascade was cut short —
/// replayed through the real applier up to a chosen point — leaves either a
/// child token resting on its plain end event, or a completed child whose
/// parent's call activity was never released. Both wedge with nothing to act
/// on; `RecoverStrandedCompletions` must detect and replay the lost step.
mod stranded_completion_net {
    use super::*;

    fn models() -> (
        crate::model::ProcessDefinition,
        crate::model::ProcessDefinition,
    ) {
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .service_task("work", "work")
            .end_event("ic_end")
            .connect("s", "work")
            .connect("work", "ic_end")
            .build()
            .unwrap();
        // Consumes no child output, so a lost release is repairable even
        // after the completed child dropped its variables (#2145).
        let parent = ProcessBuilder::new("feature")
            .start_event("start")
            .call_activity_with_propagation("implement", "ic", true, false)
            .service_task("after", "after-job")
            .end_event("end")
            .connect("start", "implement")
            .connect("implement", "after")
            .connect("after", "end")
            .build()
            .unwrap();
        (child, parent)
    }

    /// The full event history of a run up to and including the child's job
    /// completion, plus the index of the cut point chosen by `cut_after`.
    fn history(cut_after: impl Fn(&Event, Key) -> bool) -> (Vec<Event>, Key, Key) {
        let (child, parent) = models();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        log.extend(engine.apply_command(Command::DeployProcess(child)).unwrap());
        log.extend(
            engine
                .apply_command(Command::DeployProcess(parent))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::create_instance("feature"))
                .unwrap(),
        );
        let child_key = engine
            .state
            .instances
            .values()
            .find(|i| i.process_id == "ic")
            .unwrap()
            .key;
        let parent_key = engine
            .state
            .instances
            .values()
            .find(|i| i.process_id == "feature")
            .unwrap()
            .key;
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state
            .jobs
            .values()
            .find(|j| j.job_type == "work")
            .unwrap()
            .key;
        let tail = engine.apply_command(Command::complete_job(job)).unwrap();
        let cut = tail
            .iter()
            .position(|e| cut_after(e, child_key))
            .expect("cut point present");
        log.extend(tail.into_iter().take(cut + 1));
        (log, child_key, parent_key)
    }

    fn replayed(log: Vec<Event>) -> Engine {
        let mut engine = Engine::new();
        engine.apply_replayed_events(log);
        engine
    }

    fn assert_recovers(mut engine: Engine, child_key: Key, parent_key: Key) {
        assert!(
            !engine
                .pending_jobs()
                .iter()
                .any(|j| j.job_type == "after-job"),
            "precondition: the parent is wedged"
        );
        let candidates = engine.stranded_completion_candidates();
        assert_eq!(candidates, vec![child_key]);
        let command = engine.stranded_completion_command().unwrap();
        engine.apply_command(command.clone()).unwrap();
        assert!(engine.is_completed(child_key));
        assert!(engine
            .pending_jobs()
            .iter()
            .any(|j| j.job_type == "after-job" && j.instance_key == parent_key));
        // Idempotent: nothing is stranded any more, and a replay is a no-op.
        assert!(engine.stranded_completion_candidates().is_empty());
        assert!(engine.stranded_completion_command().is_none());
        let events = engine.apply_command(command).unwrap();
        assert!(events.is_empty(), "{events:?}");
    }

    #[test]
    fn replays_a_child_token_parked_on_its_plain_end_event() {
        let (log, child, parent) = history(|e, child| {
            matches!(e, Event::ElementActivated { instance_key, element_id, .. }
                if *instance_key == child && element_id == "ic_end")
        });
        assert_recovers(replayed(log), child, parent);
    }

    #[test]
    fn releases_the_parent_of_a_completed_child() {
        let (log, child, parent) = history(
            |e, child| matches!(e, Event::ProcessInstanceCompleted { instance_key } if *instance_key == child),
        );
        assert_recovers(replayed(log), child, parent);
    }

    #[test]
    fn a_call_activity_held_by_its_output_mapping_incident_is_not_released() {
        let child = ProcessBuilder::new("phase")
            .start_event("pstart")
            .end_event("pend")
            .connect("pstart", "pend")
            .build()
            .unwrap();
        let io = crate::model::IoMapping {
            inputs: Vec::new(),
            outputs: vec![crate::model::Mapping {
                source: "=assert(missing, missing != null)".to_string(),
                target: "echoed".to_string(),
            }],
        };
        let mut engine = deploy_native_call(io, child);
        engine
            .apply_command(Command::create_instance("orch"))
            .unwrap();
        assert_eq!(engine.active_incidents().len(), 1, "precondition");
        let child_key = engine
            .state
            .instances
            .values()
            .find(|i| i.process_id == "phase")
            .unwrap()
            .key;
        assert!(engine.is_completed(child_key), "precondition");
        assert!(engine.stranded_completion_candidates().is_empty());
        // Even a (forged) leader release is re-checked on the parent side
        // and refused: the call activity owns an open incident.
        let child = &engine.state.instances[&child_key];
        let release = (
            child.parent_process_instance_key.unwrap(),
            child.parent_element_instance_key.unwrap(),
        );
        let events = engine
            .apply_command(Command::RecoverStrandedCompletions {
                instance_keys: vec![child_key],
                call_releases: vec![release],
            })
            .unwrap();
        assert!(events.is_empty(), "{events:?}");
        assert_eq!(engine.active_incidents().len(), 1);
    }

    /// #2104 review: a prefix replay can stop right after a listener job's
    /// `JobCompleted`, before the next listener (or the completion continuation)
    /// is minted. The end token then owns no pending work, but it is NOT a plain
    /// stranded end event: completing it would skip the rest of a start chain or
    /// restart an end chain. The net fails closed on any listener-bearing token.
    fn listener_end_child(start: bool) -> crate::model::ProcessDefinition {
        let ls = vec![
            el(crate::model::ListenerEventType::Start, "l1"),
            el(crate::model::ListenerEventType::Start, "l2"),
        ];
        let le = vec![
            el(crate::model::ListenerEventType::End, "l1"),
            el(crate::model::ListenerEventType::End, "l2"),
        ];
        let (s, e) = if start {
            (ls, Vec::new())
        } else {
            (Vec::new(), le)
        };
        ProcessBuilder::new("ic")
            .start_event("s")
            .end_event("ic_end")
            .with_listeners("ic_end", s, e)
            .connect("s", "ic_end")
            .build()
            .unwrap()
    }

    fn cut_after_first_listener(child: crate::model::ProcessDefinition) -> Engine {
        let (_, parent) = models();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        log.extend(engine.apply_command(Command::DeployProcess(child)).unwrap());
        log.extend(
            engine
                .apply_command(Command::DeployProcess(parent))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::create_instance("feature"))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::activate_jobs("l1", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state
            .jobs
            .values()
            .find(|j| j.job_type == "l1")
            .unwrap()
            .key;
        let tail = engine.apply_command(Command::complete_job(job)).unwrap();
        let cut = tail
            .iter()
            .position(|e| matches!(e, Event::JobCompleted { job_key, .. } if *job_key == job))
            .expect("cut point present");
        log.extend(tail.into_iter().take(cut + 1));
        replayed(log)
    }

    #[test]
    fn an_interrupted_start_listener_chain_is_not_completed() {
        let engine = cut_after_first_listener(listener_end_child(true));
        assert!(engine.stranded_completion_candidates().is_empty());
    }

    #[test]
    fn a_completed_child_under_a_listener_bearing_call_activity_is_not_released() {
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .end_event("ic_end")
            .connect("s", "ic_end")
            .build()
            .unwrap();
        let parent = ProcessBuilder::new("feature")
            .start_event("start")
            .call_activity("implement", "ic")
            .with_listeners(
                "implement",
                Vec::new(),
                vec![el(crate::model::ListenerEventType::End, "l1")],
            )
            .end_event("end")
            .connect("start", "implement")
            .connect("implement", "end")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(child)).unwrap();
        engine
            .apply_command(Command::DeployProcess(parent))
            .unwrap();
        engine
            .apply_command(Command::create_instance("feature"))
            .unwrap();
        // Simulate a cut where the end-listener job was lost: drop all jobs.
        engine.state.jobs.clear();
        engine.state.jobs_by_instance.clear();
        assert!(engine.stranded_completion_candidates().is_empty());
    }

    #[test]
    fn an_interrupted_end_listener_chain_is_not_restarted() {
        let engine = cut_after_first_listener(listener_end_child(false));
        assert!(engine.stranded_completion_candidates().is_empty());
    }

    /// Replays the parent+`child` history up to (and including) the child's
    /// `ic_end` `ElementActivated` emitted by instance creation.
    fn cut_at_end_activation(child: crate::model::ProcessDefinition) -> Engine {
        let (_, parent) = models();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        log.extend(engine.apply_command(Command::DeployProcess(child)).unwrap());
        log.extend(
            engine
                .apply_command(Command::DeployProcess(parent))
                .unwrap(),
        );
        let tail = engine
            .apply_command(Command::create_instance("feature"))
            .unwrap();
        let cut = tail
            .iter()
            .position(|e| {
                matches!(e, Event::ElementActivated { element_id, .. } if element_id == "ic_end")
            })
            .expect("cut point present");
        log.extend(tail.into_iter().take(cut + 1));
        replayed(log)
    }

    /// #2104 review: after a parallel fork, a cut can keep the end token's
    /// activation but lose the sibling branch's (`SequenceFlowTaken` retains no
    /// pending activation). Completing the end token would skip that branch.
    #[test]
    fn a_forked_child_end_token_is_not_completed() {
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .parallel_gateway("fork")
            .end_event("ic_end")
            .service_task("work", "work")
            .end_event("work_end")
            .connect("s", "fork")
            // `work` first, so the fork activates `ic_end` before `work`.
            .connect("fork", "work")
            .connect("fork", "ic_end")
            .connect("work", "work_end")
            .build()
            .unwrap();
        let engine = cut_at_end_activation(child);
        assert!(engine.stranded_completion_candidates().is_empty());
    }

    /// #2104 review: `ElementActivated` precedes the input-scope writes, so a
    /// cut there leaves an input-mapped end event with its inputs unapplied.
    #[test]
    fn an_input_mapped_end_event_is_not_completed() {
        let child = ProcessBuilder::new("ic")
            .start_event("s")
            .end_event("ic_end")
            .with_io(
                "ic_end",
                crate::model::IoMapping {
                    inputs: vec![crate::model::Mapping {
                        source: "=1".to_string(),
                        target: "local".to_string(),
                    }],
                    outputs: Vec::new(),
                },
            )
            .connect("s", "ic_end")
            .build()
            .unwrap();
        let engine = cut_at_end_activation(child);
        assert!(engine.stranded_completion_candidates().is_empty());
    }

    /// #2165: a legacy child (written by a binary without the net) that owns a
    /// process-level message subscription — a message event sub-process armed
    /// on the child's process scope — when its completion cascade was cut.
    /// For every cut point in the cascade, the recovery must leave the tree
    /// moving (child completed, parent released) with the subscription closed,
    /// never stuck; and two replicas replaying the same log must emit the same
    /// events and land on the same state.
    fn esp_child(interrupting: bool) -> crate::model::ProcessDefinition {
        ProcessBuilder::new("ic")
            .start_event("s")
            .service_task("work", "work")
            .end_event("ic_end")
            .connect("s", "work")
            .connect("work", "ic_end")
            .event_sub_process(
                "esp",
                "esp_start",
                crate::model::EventSubProcessTrigger::Message {
                    message_name: "m".into(),
                    correlation_key: "orderId".into(),
                },
                interrupting,
            )
            .start_event("esp_start")
            .service_task("esp_work", "esp")
            .end_event("esp_end")
            .connect("esp_start", "esp_work")
            .connect("esp_work", "esp_end")
            .contained_in("esp_start", "esp")
            .contained_in("esp_work", "esp")
            .contained_in("esp_end", "esp")
            .build()
            .unwrap()
    }

    /// The child's history up to its job completion, plus that completion's
    /// cascade (which closes the ESP subscription).
    fn esp_history(interrupting: bool) -> (Vec<Event>, Vec<Event>, Key, Key) {
        let (_, parent) = models();
        let mut engine = Engine::new();
        let mut log = Vec::new();
        log.extend(
            engine
                .apply_command(Command::DeployProcess(esp_child(interrupting)))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::DeployProcess(parent))
                .unwrap(),
        );
        log.extend(
            engine
                .apply_command(Command::create_instance_with(
                    "feature",
                    vars(&[("orderId", Value::Int(7))]),
                ))
                .unwrap(),
        );
        let key_of = |engine: &Engine, id: &str| {
            engine
                .state
                .instances
                .values()
                .find(|i| i.process_id == id)
                .unwrap()
                .key
        };
        let (child_key, parent_key) = (key_of(&engine, "ic"), key_of(&engine, "feature"));
        assert_eq!(open_subscriptions(&engine, child_key), 1, "ESP armed");
        log.extend(
            engine
                .apply_command(Command::activate_jobs("work", "w", 1, 60_000, 0))
                .unwrap(),
        );
        let job = engine
            .state
            .jobs
            .values()
            .find(|j| j.job_type == "work")
            .unwrap()
            .key;
        let tail = engine.apply_command(Command::complete_job(job)).unwrap();
        (log, tail, child_key, parent_key)
    }

    fn open_subscriptions(engine: &Engine, instance: Key) -> usize {
        use crate::state::MessageSubscriptionState as S;
        engine
            .state
            .message_subscriptions
            .values()
            .filter(|x| x.instance_key == instance && matches!(x.state, S::Open | S::Opening))
            .count()
    }

    fn esp_cut_recovers(interrupting: bool) {
        let (prefix, tail, child, parent) = esp_history(interrupting);
        let mut stranded_cuts = 0;
        for cut in 0..tail.len() {
            let mut log = prefix.clone();
            log.extend(tail.iter().take(cut + 1).cloned());
            let mut leader = replayed(log.clone());
            let mut follower = replayed(log);
            // The net owns the child's completion cascade: cuts after the
            // parent's call activity has left `implement` are parent-side
            // flow cuts, outside this guard.
            let parked = leader
                .state
                .instances
                .get(&parent)
                .is_some_and(|p| p.active.values().any(|id| id == "implement"));
            if !parked {
                break;
            }
            let candidates = leader.stranded_completion_candidates();
            assert_eq!(
                candidates,
                follower.stranded_completion_candidates(),
                "cut {cut}: replica-identical candidates"
            );
            if leader.is_completed(child)
                && leader
                    .pending_jobs()
                    .iter()
                    .any(|j| j.job_type == "after-job" && j.instance_key == parent)
            {
                // The cascade already went through: nothing to repair.
                assert!(candidates.is_empty(), "cut {cut}: {candidates:?}");
            } else if !candidates.is_empty() {
                stranded_cuts += 1;
                let cmd = Command::RecoverStrandedCompletions {
                    instance_keys: candidates,
                    call_releases: Vec::new(),
                };
                let a = leader.apply_command(cmd.clone()).unwrap();
                let b = follower.apply_command(cmd).unwrap();
                assert_eq!(a, b, "cut {cut}: replica-identical repair events");
                assert!(leader.is_completed(child), "cut {cut}: child completed");
                assert!(
                    leader
                        .pending_jobs()
                        .iter()
                        .any(|j| j.job_type == "after-job" && j.instance_key == parent),
                    "cut {cut}: parent released"
                );
                assert!(leader.stranded_completion_candidates().is_empty());
            } else {
                // Not a candidate: never a child that is done, nor one whose
                // last step completed its end event (#2165 — that drained
                // shape must be repaired). Only cuts that would skip an
                // element (before `ic_end` activates) stay out of scope and
                // fail closed.
                assert!(
                    !leader.is_completed(child),
                    "cut {cut}: completed child left its parent parked"
                );
                let c = leader.state.instances.get(&child).unwrap();
                assert!(
                    c.last_root_completed.as_deref() != Some("ic_end"),
                    "cut {cut}: drained child past its end event not repaired"
                );
                assert!(
                    !c.active.values().any(|id| id == "ic_end"),
                    "cut {cut}: end-event token not repaired"
                );
                continue;
            }
            assert_eq!(
                open_subscriptions(&leader, child),
                0,
                "cut {cut}: ESP subscription closed with the child"
            );
            // A late message for the closed subscription starts nothing.
            let late = leader
                .apply_command(Command::CorrelateMessage {
                    synchronous_correlation: false,
                    message_name: "m".into(),
                    correlation_key: "7".into(),
                    variables: Default::default(),
                    business_id: None,
                    message_key: None,
                    time_to_live: None,
                    message_id: None,
                    deadline: None,
                })
                .unwrap();
            assert!(
                !late.iter().any(|e| matches!(e,
                    Event::ElementActivated { instance_key, .. } if *instance_key == child)),
                "cut {cut}: message reopened the completed child: {late:?}"
            );
            assert_eq!(
                format!("{:?}", leader.state.instances.get(&child).map(|i| &i.state)),
                format!(
                    "{:?}",
                    follower.state.instances.get(&child).map(|i| &i.state)
                ),
                "cut {cut}: replica-identical child state"
            );
        }
        assert!(
            stranded_cuts >= 5,
            "end-token and drained shapes exercised: {stranded_cuts}"
        );
    }

    #[test]
    fn a_legacy_child_with_a_non_interrupting_message_esp_is_recovered() {
        esp_cut_recovers(false);
    }

    #[test]
    fn a_legacy_child_with_an_interrupting_message_esp_is_recovered() {
        esp_cut_recovers(true);
    }

    #[test]
    fn healthy_and_working_instances_are_never_candidates() {
        let (child, parent) = models();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(child)).unwrap();
        engine
            .apply_command(Command::DeployProcess(parent))
            .unwrap();
        engine
            .apply_command(Command::create_instance("feature"))
            .unwrap();
        assert!(engine.stranded_completion_candidates().is_empty());
        complete_one(&mut engine, "work");
        assert!(engine.stranded_completion_candidates().is_empty());
        let keys: Vec<Key> = engine.state.instances.keys().copied().collect();
        let events = engine
            .apply_command(Command::RecoverStrandedCompletions {
                call_releases: keys.iter().map(|k| (*k, *k)).collect(),
                instance_keys: keys,
            })
            .unwrap();
        assert!(events.is_empty(), "{events:?}");
    }
}

#[test]
fn a_call_activity_journals_the_child_seed_inline_before_the_child_activation() {
    // Zeebe parity (#2114): `CallActivityProcessor.finalizeActivation` mints the
    // child key and copies its seed variables inline, while the child PROCESS
    // activation is a queued follow-up. The seed record must precede the
    // child's creation, name the same child key and carry the same variables.
    let mut engine = deploy_native_call(Default::default(), phase_process("phase", "work"));
    let created = engine
        .apply_command(Command::create_instance_with(
            "orch",
            vars(&[("cfg", Value::Int(1))]),
        ))
        .unwrap();
    let parent_key = parent_key_of(&created, "orch");
    let seed_at = created
        .iter()
        .position(|e| matches!(e, Event::CalledProcessSeeded { .. }))
        .expect("the spawn journals the child seed");
    let created_at = created
        .iter()
        .position(|e| {
            matches!(e, Event::ProcessInstanceCreated { process_id, .. } if process_id == "phase")
        })
        .expect("the child is created");
    assert!(
        seed_at < created_at,
        "seed is inline, ahead of the queued child activation"
    );
    let (
        Event::CalledProcessSeeded {
            instance_key,
            child_instance_key,
            variables: seed,
            ..
        },
        Event::ProcessInstanceCreated {
            instance_key: child_key,
            variables,
            ..
        },
    ) = (&created[seed_at], &created[created_at])
    else {
        unreachable!()
    };
    assert_eq!(*instance_key, parent_key);
    assert_eq!(child_instance_key, child_key);
    assert_eq!(seed, variables);
    assert_eq!(seed.get("cfg"), Some(&Value::Int(1)));
}

// #2847 cost ratchet, extending the #1827 guard above to the plain
// one-service-task drain (the SDK performance matrix's shape): the work one
// activate + complete does must not grow with the backlog. Every test-only
// scan probe the engine carries is summed — a deterministic op count, not a
// wall-clock — and compared at a 10x larger backlog.
//
// The probes also feed `entries_examined` (#3010), which adds the size of
// every read: a whole-map scan adds the map's length, so even a fixed number
// of O(backlog) scans makes the cost grow with the backlog and fails the
// ratchet (`the_cost_ratchet_turns_red_on_a_full_backlog_scan` proves it).
fn single_task_drain_scan_cost(backlog: usize) -> usize {
    single_task_drain_cost(backlog, false)
}

fn single_task_drain_cost(backlog: usize, inject_backlog_scan: bool) -> usize {
    let mut engine = Engine::new();
    engine.inject_backlog_scan.set(inject_backlog_scan);
    deploy_orch_calling_leaf(&mut engine);
    for _ in 0..backlog {
        engine
            .apply_command(Command::create_instance("leaf"))
            .unwrap();
    }
    let active_before = engine
        .state
        .instances
        .values()
        .filter(|i| i.state == ProcessInstanceState::Active)
        .count();
    assert_eq!(active_before, backlog);
    reset_probes(&engine);
    let jobs = engine.activate_jobs("leaf-job", "w", 1, 30_000, 0);
    assert_eq!(jobs.len(), 1);
    engine
        .apply_command(Command::complete_job(jobs[0].key))
        .unwrap();
    // The completed job ends its single-task instance: the active backlog
    // falls by exactly one per completion (the gauge's engine-side truth).
    let active_after = engine
        .state
        .instances
        .values()
        .filter(|i| i.state == ProcessInstanceState::Active)
        .count();
    assert_eq!(
        active_after,
        backlog - 1,
        "one completion ends one instance"
    );
    probed_cost(&engine)
}

fn reset_probes(engine: &Engine) {
    for probe in [
        &engine.user_task_scan_count,
        &engine.scope_scan_count,
        &engine.resource_scan_count,
        &engine.cascade_scan_count,
        &engine.buffer_scan_count,
        &engine.entries_examined,
    ] {
        probe.set(0);
    }
}

/// Every test-only probe summed: scan counts plus entries examined (#3010).
fn probed_cost(engine: &Engine) -> usize {
    engine.user_task_scan_count.get()
        + engine.scope_scan_count.get()
        + engine.resource_scan_count.get()
        + engine.cascade_scan_count.get()
        + engine.buffer_scan_count.get()
        + engine.entries_examined.get()
}

// #3010: a terminate end event tears the instance down through
// `discard_instance_token_events` → `instance_resources`, which reads the
// instance's live resources from the per-instance indexes, so its cost must
// not grow with the backlog of other instances' jobs.
fn terminate_end_cost(backlog: usize, inject_backlog_scan: bool) -> usize {
    let mut engine = Engine::new();
    engine.inject_backlog_scan.set(inject_backlog_scan);
    let def = ProcessBuilder::new("term")
        .start_event("s")
        .service_task("work", "term-job")
        .terminate_end_event("kill")
        .connect("s", "work")
        .connect("work", "kill")
        .build()
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    for _ in 0..backlog {
        engine
            .apply_command(Command::create_instance("term"))
            .unwrap();
    }
    reset_probes(&engine);
    let jobs = engine.activate_jobs("term-job", "w", 1, 30_000, 0);
    assert_eq!(jobs.len(), 1);
    let victim = jobs[0].instance_key;
    engine
        .apply_command(Command::complete_job(jobs[0].key))
        .unwrap();
    assert_eq!(
        engine.state.instances[&victim].state,
        ProcessInstanceState::Completed
    );
    probed_cost(&engine)
}

#[test]
fn per_terminate_end_cost_does_not_grow_with_the_backlog() {
    let small = terminate_end_cost(100, false);
    let large = terminate_end_cost(1_000, false);
    assert!(
        within_cost_ratchet(small, large),
        "per-terminate-end cost grew with the backlog: {small} at 100 \
         pending vs {large} at 1,000"
    );
}

#[test]
fn the_terminate_end_ratchet_turns_red_on_a_full_backlog_scan() {
    let small = terminate_end_cost(100, true);
    let large = terminate_end_cost(1_000, true);
    assert!(
        !within_cost_ratchet(small, large),
        "an injected full-backlog scan must fail the ratchet: {small} at 100 \
         pending vs {large} at 1,000"
    );
}

/// k = 2 with a +2 floor so a constant cost still passes, while a cost that
/// grows with the backlog (more scans, or bigger ones) fails.
fn within_cost_ratchet(small: usize, large: usize) -> bool {
    large <= small.saturating_mul(2).saturating_add(2)
}

#[test]
fn per_completion_cost_does_not_grow_with_the_backlog() {
    let small = single_task_drain_scan_cost(100);
    let large = single_task_drain_scan_cost(1_000);
    assert!(
        within_cost_ratchet(small, large),
        "per-completion cost grew with the backlog: {small} at 100 \
         pending vs {large} at 1,000"
    );
}

// #3010: the ratchet must see a FIXED number of whole-backlog scans, which
// the scan counters alone could not. Inject one full job-map scan per
// teardown read and require the ratchet to fail.
#[test]
fn the_cost_ratchet_turns_red_on_a_full_backlog_scan() {
    let small = single_task_drain_cost(100, true);
    let large = single_task_drain_cost(1_000, true);
    assert!(
        !within_cost_ratchet(small, large),
        "an injected full-backlog scan must fail the ratchet: {small} at 100 \
         pending vs {large} at 1,000"
    );
}

/// #4517 review: a terminated call chain deeper than the minimum visit budget
/// still drains one leaf per `max_remove == 1` call instead of restarting at
/// the same root forever.
#[test]
fn retire_instances_leaf_first_drains_a_chain_deeper_than_the_scan_floor() {
    let def = ProcessBuilder::new("deep")
        .start_event("s")
        .call_activity("c", "deep")
        .end_event("e")
        .connect("s", "c")
        .connect("c", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("deep"))
        .unwrap();
    let root = parent_key_of(&created, "deep");
    let depth = engine.state.instances.len();
    assert!(depth > 64, "chain depth {depth}");
    engine
        .apply_command(Command::cancel_instance(root))
        .unwrap();
    let none = |_: Key| false;
    for _ in 0..depth {
        let (removed, _) = engine.retire_instances_leaf_first_with(&[root], 1, &none);
        assert_eq!(removed.len(), 1, "no progress");
    }
    assert!(engine.state.instances.is_empty());
}

/// #4517 review: a wide ended tree drains one child per call under a budget
/// of one and the root goes last.
#[test]
fn retire_instances_leaf_first_drains_a_wide_tree() {
    let callee = ProcessBuilder::new("callee")
        .start_event("cs")
        .user_task("ut")
        .end_event("ce")
        .connect("cs", "ut")
        .connect("ut", "ce")
        .build()
        .unwrap();
    let def = ProcessBuilder::new("wide")
        .start_event("start")
        .call_activity("each", "callee")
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
        .end_event("done")
        .connect("start", "each")
        .connect("each", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(callee))
        .unwrap();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let items = (0..200).map(Value::Int).collect();
    let created = engine
        .apply_command(Command::create_instance_with(
            "wide",
            vars(&[("items", Value::List(items))]),
        ))
        .unwrap();
    let root = parent_key_of(&created, "wide");
    engine
        .apply_command(Command::cancel_instance(root))
        .unwrap();
    let none = |_: Key| false;
    for _ in 0..200 {
        let (removed, deferred) = engine.retire_instances_leaf_first_with(&[root], 1, &none);
        assert_eq!(removed.len(), 1);
        assert_ne!(removed, vec![root]);
        assert_eq!(deferred, vec![root]);
    }
    assert_eq!(
        engine.retire_instances_leaf_first_with(&[root], 1, &none),
        (vec![root], vec![])
    );
}
