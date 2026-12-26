//! #2709: targeted compensation — a compensation throw with `activityRef`
//! compensates only the referenced activity (Zeebe
//! `ExecutableCompensation.referenceCompensationActivity`).
use super::*;

fn activate_all(engine: &mut Engine, job_type: &str) -> Vec<Key> {
    engine
        .activate_jobs(job_type, "test-worker", 10, 60_000, 0)
        .into_iter()
        .map(|j| j.key)
        .collect()
}

fn complete_all(engine: &mut Engine, job_type: &str) -> usize {
    let mut n = 0;
    loop {
        let jobs = activate_all(engine, job_type);
        if jobs.is_empty() {
            return n;
        }
        for job in jobs {
            engine.apply_command(Command::complete_job(job)).unwrap();
            n += 1;
        }
    }
}

/// ```text
/// start -> bookA(comp -> cancelA) -> bookB(comp -> cancelB) -> throw(activityRef=<target>) -> done
/// ```
fn two_compensable(target: &str) -> ProcessDefinition {
    ProcessBuilder::new("comp-ref")
        .start_event("start")
        .service_task("bookA", "book-a")
        .compensation_boundary_event("compA", "bookA", "cancelA")
        .service_task("cancelA", "cancel-a")
        .service_task("bookB", "book-b")
        .compensation_boundary_event("compB", "bookB", "cancelB")
        .service_task("cancelB", "cancel-b")
        .compensation_throw_event_for("throw", target)
        .end_event("done")
        .connect("start", "bookA")
        .connect("bookA", "bookB")
        .connect("bookB", "throw")
        .connect("throw", "done")
        .build()
        .unwrap()
}

// zeebe-cells: event:intermediate-throw:compensation
#[test]
fn targeted_throw_compensates_only_the_referenced_activity() {
    for (target, ran, skipped) in [
        ("bookA", "cancel-a", "cancel-b"),
        ("bookB", "cancel-b", "cancel-a"),
    ] {
        let mut engine = Engine::new();
        engine
            .apply_command(Command::DeployProcess(two_compensable(target)))
            .unwrap();
        let created = engine
            .apply_command(Command::create_instance("comp-ref"))
            .unwrap();
        let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
        assert_eq!(complete_all(&mut engine, "book-a"), 1);
        assert_eq!(complete_all(&mut engine, "book-b"), 1);
        assert!(
            activate_all(&mut engine, skipped).is_empty(),
            "activityRef={target}: the other activity's handler must not run"
        );
        let handlers = activate_all(&mut engine, ran);
        assert_eq!(handlers.len(), 1, "activityRef={target}");
        assert!(!engine.is_completed(instance_key));
        engine
            .apply_command(Command::complete_job(handlers[0]))
            .unwrap();
        assert!(engine.is_completed(instance_key), "activityRef={target}");
    }
}

/// A second, whole-scope throw after a targeted one still compensates the
/// activity the targeted throw skipped (its subscription was not consumed).
#[test]
fn targeted_throw_leaves_other_subscriptions_for_a_later_throw() {
    let def = ProcessBuilder::new("comp-ref-then-all")
        .start_event("start")
        .service_task("bookA", "book-a")
        .compensation_boundary_event("compA", "bookA", "cancelA")
        .service_task("cancelA", "cancel-a")
        .service_task("bookB", "book-b")
        .compensation_boundary_event("compB", "bookB", "cancelB")
        .service_task("cancelB", "cancel-b")
        .compensation_throw_event_for("throwB", "bookB")
        .compensation_throw_event("throwAll")
        .end_event("done")
        .connect("start", "bookA")
        .connect("bookA", "bookB")
        .connect("bookB", "throwB")
        .connect("throwB", "throwAll")
        .connect("throwAll", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("comp-ref-then-all"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    complete_all(&mut engine, "book-a");
    complete_all(&mut engine, "book-b");
    assert!(activate_all(&mut engine, "cancel-a").is_empty());
    assert_eq!(complete_all(&mut engine, "cancel-b"), 1);
    // The whole-scope throw now compensates bookA only: bookB's subscription
    // was consumed by the targeted throw.
    assert_eq!(complete_all(&mut engine, "cancel-a"), 1);
    assert!(activate_all(&mut engine, "cancel-b").is_empty());
    assert!(engine.is_completed(instance_key));
}

/// A referenced sub-process (no compensation boundary of its own) compensates
/// the handlers nested inside it — and nothing outside it.
///
/// ```text
/// start -> bookA(comp -> cancelA) -> sub[ s -> inner(comp -> cancelInner) -> e ] -> throw(activityRef=sub) -> done
/// ```
#[test]
fn targeted_throw_on_a_subprocess_compensates_its_inner_handlers() {
    let def = ProcessBuilder::new("comp-ref-sub")
        .start_event("start")
        .service_task("bookA", "book-a")
        .compensation_boundary_event("compA", "bookA", "cancelA")
        .service_task("cancelA", "cancel-a")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .service_task("inner", "book-inner")
        .contained_in("inner", "sub")
        .compensation_boundary_event("compInner", "inner", "cancelInner")
        .contained_in("compInner", "sub")
        .service_task("cancelInner", "cancel-inner")
        .contained_in("cancelInner", "sub")
        .end_event("sub_end")
        .contained_in("sub_end", "sub")
        .compensation_throw_event_for("throw", "sub")
        .end_event("done")
        .connect("start", "bookA")
        .connect("bookA", "sub")
        .connect("sub_start", "inner")
        .connect("inner", "sub_end")
        .connect("sub", "throw")
        .connect("throw", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("comp-ref-sub"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    complete_all(&mut engine, "book-a");
    complete_all(&mut engine, "book-inner");
    assert!(activate_all(&mut engine, "cancel-a").is_empty());
    assert!(!engine.is_completed(instance_key));
    assert_eq!(complete_all(&mut engine, "cancel-inner"), 1);
    assert!(engine.is_completed(instance_key));
    assert!(engine
        .instance(instance_key)
        .unwrap()
        .compensation_waits
        .is_empty());
}

fn mi(sequential: bool) -> crate::model::MultiInstance {
    crate::model::MultiInstance {
        input_collection: "=items".to_string(),
        input_element: Some("item".to_string()),
        output_collection: None,
        output_element: None,
        completion_condition: None,
        cancel_remaining_instances: true,
        sequential,
    }
}

fn three_items() -> BTreeMap<String, Value> {
    BTreeMap::from([(
        "items".to_string(),
        Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
    )])
}

/// A referenced multi-instance task: every completed instance is compensated
/// (one handler per instance), and the sibling activity is not.
///
/// ```text
/// start -> other(comp -> cancelOther) -> each*(comp -> cancelEach) -> throw(activityRef=each) -> done
/// ```
#[test]
fn targeted_throw_on_a_multi_instance_task_compensates_every_completed_instance() {
    for sequential in [false, true] {
        let def = ProcessBuilder::new("comp-ref-mi")
            .start_event("start")
            .service_task("other", "book-other")
            .compensation_boundary_event("compOther", "other", "cancelOther")
            .service_task("cancelOther", "cancel-other")
            .service_task("each", "book-each")
            .with_multi_instance("each", mi(sequential))
            .compensation_boundary_event("compEach", "each", "cancelEach")
            .service_task("cancelEach", "cancel-each")
            .compensation_throw_event_for("throw", "each")
            .end_event("done")
            .connect("start", "other")
            .connect("other", "each")
            .connect("each", "throw")
            .connect("throw", "done")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        let created = engine
            .apply_command(Command::create_instance_with("comp-ref-mi", three_items()))
            .unwrap();
        let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
        complete_all(&mut engine, "book-other");
        assert_eq!(complete_all(&mut engine, "book-each"), 3);
        assert!(activate_all(&mut engine, "cancel-other").is_empty());
        assert_eq!(
            complete_all(&mut engine, "cancel-each"),
            3,
            "sequential={sequential}: one handler per completed instance"
        );
        assert!(engine.is_completed(instance_key), "sequential={sequential}");
        assert!(engine
            .instance(instance_key)
            .unwrap()
            .compensation_waits
            .is_empty());
    }
}

/// A referenced multi-instance sub-process: every completed instance's nested
/// handlers run.
#[test]
fn targeted_throw_on_a_multi_instance_subprocess_compensates_every_instance() {
    let def = ProcessBuilder::new("comp-ref-mi-sub")
        .start_event("start")
        .service_task("other", "book-other")
        .compensation_boundary_event("compOther", "other", "cancelOther")
        .service_task("cancelOther", "cancel-other")
        .sub_process("each", "sub_start")
        .with_multi_instance("each", mi(false))
        .start_event("sub_start")
        .contained_in("sub_start", "each")
        .service_task("inner", "book-inner")
        .contained_in("inner", "each")
        .compensation_boundary_event("compInner", "inner", "cancelInner")
        .contained_in("compInner", "each")
        .service_task("cancelInner", "cancel-inner")
        .contained_in("cancelInner", "each")
        .end_event("sub_end")
        .contained_in("sub_end", "each")
        .compensation_throw_event_for("throw", "each")
        .end_event("done")
        .connect("start", "other")
        .connect("other", "each")
        .connect("sub_start", "inner")
        .connect("inner", "sub_end")
        .connect("each", "throw")
        .connect("throw", "done")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance_with(
            "comp-ref-mi-sub",
            three_items(),
        ))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    complete_all(&mut engine, "book-other");
    assert_eq!(complete_all(&mut engine, "book-inner"), 3);
    assert!(activate_all(&mut engine, "cancel-other").is_empty());
    assert_eq!(complete_all(&mut engine, "cancel-inner"), 3);
    assert!(engine.is_completed(instance_key));
}

/// A targeted throw inside an event sub-process compensates the referenced
/// activity of the event sub-process's ENCLOSING scope (Zeebe allows the
/// reference there, `CompensationEventDefinitionValidator`).
///
/// ```text
/// start -> book(comp -> cancel) -> other(comp -> cancelOther) -> hold -> done
/// esp(signal "sig", non-interrupting)[ esp_start -> throw(activityRef=book) -> esp_end ]
/// ```
#[test]
fn targeted_throw_in_an_event_subprocess_compensates_the_enclosing_scope_activity() {
    let def = ProcessBuilder::new("comp-ref-esp")
        .start_event("start")
        .service_task("book", "book")
        .compensation_boundary_event("comp", "book", "cancel")
        .service_task("cancel", "cancel")
        .service_task("other", "book-other")
        .compensation_boundary_event("compOther", "other", "cancelOther")
        .service_task("cancelOther", "cancel-other")
        .service_task("hold", "hold")
        .end_event("done")
        .connect("start", "book")
        .connect("book", "other")
        .connect("other", "hold")
        .connect("hold", "done")
        .event_sub_process(
            "esp",
            "esp_start",
            crate::model::EventSubProcessTrigger::Signal {
                signal_name: "sig".into(),
            },
            false,
        )
        .start_event("esp_start")
        .contained_in("esp_start", "esp")
        .compensation_throw_event_for("throw", "book")
        .contained_in("throw", "esp")
        .end_event("esp_end")
        .contained_in("esp_end", "esp")
        .connect("esp_start", "throw")
        .connect("throw", "esp_end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("comp-ref-esp"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    complete_all(&mut engine, "book");
    complete_all(&mut engine, "book-other");
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "sig".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    assert!(activate_all(&mut engine, "cancel-other").is_empty());
    assert_eq!(complete_all(&mut engine, "cancel"), 1);
    assert_eq!(complete_all(&mut engine, "hold"), 1);
    assert!(engine.is_completed(instance_key));
}

/// A referenced multi-instance task over an EMPTY input collection completed
/// zero instances, so a targeted throw runs no handler (the body's own
/// subscription is consumed silently) and the throw completes.
#[test]
fn targeted_throw_on_an_empty_multi_instance_runs_no_handler() {
    for sequential in [false, true] {
        let def = ProcessBuilder::new("comp-ref-mi-empty")
            .start_event("start")
            .parallel_gateway("fork")
            .service_task("hold", "hold")
            .end_event("holdDone")
            .service_task("each", "book-each")
            .with_multi_instance("each", mi(sequential))
            .compensation_boundary_event("compEach", "each", "cancelEach")
            .service_task("cancelEach", "cancel-each")
            .compensation_throw_event_for("throw", "each")
            .end_event("done")
            .connect("start", "fork")
            .connect("fork", "each")
            .connect("fork", "hold")
            .connect("hold", "holdDone")
            .connect("each", "throw")
            .connect("throw", "done")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        let created = engine
            .apply_command(Command::create_instance_with(
                "comp-ref-mi-empty",
                BTreeMap::from([("items".to_string(), Value::List(vec![]))]),
            ))
            .unwrap();
        let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
        assert_eq!(
            complete_all(&mut engine, "cancel-each"),
            0,
            "sequential={sequential}: zero completed instances, zero handlers"
        );
        // The `hold` branch keeps the instance alive, so instance completion
        // cannot mask a wait leaked by the zero-handler throw.
        assert!(
            !engine.is_completed(instance_key),
            "sequential={sequential}"
        );
        let inst = engine.instance(instance_key).unwrap();
        assert!(
            inst.compensation_waits.is_empty(),
            "sequential={sequential}: zero-handler throw leaves no wait"
        );
        assert!(inst.compensable.is_empty(), "body subscription consumed");
        assert_eq!(complete_all(&mut engine, "hold"), 1);
        assert!(engine.is_completed(instance_key), "sequential={sequential}");
    }
}

/// #2720 review: an event-sub-process throw targeting its enclosing scope
/// activates the handler in the ENCLOSING scope, so a job-type expression
/// reads that scope's variables, not a shadowing event-sub-process local.
#[test]
fn targeted_throw_in_an_event_subprocess_activates_the_handler_in_the_enclosing_scope() {
    let def = ProcessBuilder::new("comp-ref-esp-shadow")
        .start_event("start")
        .service_task("book", "book")
        .compensation_boundary_event("comp", "book", "cancel")
        .service_task("cancel", "=\"cancel-\" + kind")
        .service_task("hold", "hold")
        .end_event("done")
        .connect("start", "book")
        .connect("book", "hold")
        .connect("hold", "done")
        .event_sub_process(
            "esp",
            "esp_start",
            crate::model::EventSubProcessTrigger::Signal {
                signal_name: "sig".into(),
            },
            false,
        )
        .with_io(
            "esp",
            crate::model::IoMapping {
                inputs: vec![crate::model::Mapping {
                    source: "=\"inner\"".to_string(),
                    target: "kind".to_string(),
                }],
                outputs: Vec::new(),
            },
        )
        .start_event("esp_start")
        .contained_in("esp_start", "esp")
        .compensation_throw_event_for("throw", "book")
        .contained_in("throw", "esp")
        .end_event("esp_end")
        .contained_in("esp_end", "esp")
        .connect("esp_start", "throw")
        .connect("throw", "esp_end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let mut vars = BTreeMap::new();
    vars.insert("kind".to_string(), Value::Str("outer".into()));
    let created = engine
        .apply_command(Command::create_instance_with("comp-ref-esp-shadow", vars))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    complete_all(&mut engine, "book");
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "sig".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    assert!(activate_all(&mut engine, "cancel-inner").is_empty());
    assert_eq!(complete_all(&mut engine, "cancel-outer"), 1);
    assert_eq!(complete_all(&mut engine, "hold"), 1);
    assert!(engine.is_completed(instance_key));
}

/// #2720 review: a builder-made definition whose targeted throw names a
/// missing / non-compensable / out-of-scope activity is rejected at build
/// AND at direct deployment (which bypasses the builder).
#[test]
fn invalid_compensation_reference_is_rejected_at_build_and_deploy() {
    use crate::model::BuildError;
    let missing = ProcessBuilder::new("bad-ref")
        .start_event("start")
        .compensation_throw_event_for("throw", "missing")
        .end_event("done")
        .connect("start", "throw")
        .connect("throw", "done");
    let not_compensable = ProcessBuilder::new("bad-ref")
        .start_event("start")
        .service_task("plain", "plain")
        .compensation_throw_event_for("throw", "plain")
        .end_event("done")
        .connect("start", "plain")
        .connect("plain", "throw")
        .connect("throw", "done");
    for (builder, needle) in [
        (missing, "doesn't exist"),
        (
            not_compensable,
            "compensation boundary event or be a subprocess",
        ),
    ] {
        let err = builder.build().map(|_| ()).unwrap_err();
        assert!(
            matches!(&err, BuildError::InvalidCompensationReference { reason, .. } if reason.contains(needle)),
            "{err}"
        );
    }
    // Direct deployment bypasses the builder: corrupt a valid definition's
    // throw reference after build.
    let mut def = two_compensable("bookA");
    if let Some(e) = def.elements.get_mut("throw") {
        e.kind = ElementKind::CompensationActivityThrowEvent {
            activity_ref: "missing".into(),
        };
    }
    let err = Engine::new()
        .apply_command(Command::DeployProcess(def))
        .unwrap_err();
    assert!(err.to_string().contains("doesn't exist"), "{err}");
}

/// #2720 review: a same-scope `activityRef` naming a completed
/// non-interrupting event sub-process is a valid target (it owns a token scope
/// and records a scope subscription, like an embedded sub-process), and the
/// throw compensates the handlers nested inside it.
///
/// ```text
/// start -> hold -> throw(activityRef=esp) -> done
/// esp (signal, non-interrupting) [ esp_start -> book(comp -> cancel) -> esp_end ]
/// ```
#[test]
fn targeted_throw_on_a_completed_event_subprocess_compensates_its_inner_handlers() {
    let def = ProcessBuilder::new("comp-ref-esp-target")
        .start_event("start")
        .service_task("hold", "hold")
        .compensation_throw_event_for("throw", "esp")
        .end_event("done")
        .connect("start", "hold")
        .connect("hold", "throw")
        .connect("throw", "done")
        .event_sub_process(
            "esp",
            "esp_start",
            crate::model::EventSubProcessTrigger::Signal {
                signal_name: "sig".into(),
            },
            false,
        )
        .start_event("esp_start")
        .contained_in("esp_start", "esp")
        .service_task("book", "book")
        .contained_in("book", "esp")
        .compensation_boundary_event("comp", "book", "cancel")
        .contained_in("comp", "esp")
        .service_task("cancel", "cancel")
        .contained_in("cancel", "esp")
        .end_event("esp_end")
        .contained_in("esp_end", "esp")
        .connect("esp_start", "book")
        .connect("book", "esp_end")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let created = engine
        .apply_command(Command::create_instance("comp-ref-esp-target"))
        .unwrap();
    let instance_key = created.iter().find_map(|e| e.instance_key()).unwrap();
    engine
        .apply_command(Command::BroadcastSignal {
            signal_key: None,
            signal_name: "sig".into(),
            variables: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(complete_all(&mut engine, "book"), 1);
    assert_eq!(complete_all(&mut engine, "hold"), 1);
    assert_eq!(complete_all(&mut engine, "cancel"), 1);
    assert!(engine.is_completed(instance_key));
}

/// `s -> task(comp -> cancel) -> next -> throw(activityRef=task) -> e`;
/// `task` is multi-instance when `multi`.
fn migration_shape(process: &str, multi: bool) -> ProcessDefinition {
    let mut b = ProcessBuilder::new(process)
        .start_event("s")
        .service_task("task", "book");
    if multi {
        b = b.with_multi_instance("task", mi(false));
    }
    b.compensation_boundary_event("comp", "task", "cancel")
        .service_task("cancel", "cancel")
        .service_task("next", "next")
        .compensation_throw_event_for("throw", "task")
        .end_event("e")
        .connect("s", "task")
        .connect("task", "next")
        .connect("next", "throw")
        .connect("throw", "e")
        .build()
        .unwrap()
}

/// #2720 review: a completed PLAIN activity migrated onto a multi-instance
/// activity keeps its compensation subscription as a plain one. A targeted
/// throw at the (now multi-instance) activity must run its handler exactly
/// once — never consume the subscription as an empty multi-instance body.
#[test]
fn completed_plain_activity_migrated_to_multi_instance_still_compensates_once() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(migration_shape("src", false)))
        .unwrap();
    let target_key = engine
        .apply_command(Command::DeployProcess(migration_shape("dst", true)))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance("src"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    assert_eq!(complete_all(&mut engine, "book"), 1);
    engine
        .apply_command(Command::migrate_instance(
            inst,
            target_key,
            ["task", "comp", "cancel", "next", "throw"]
                .iter()
                .map(|id| (id.to_string(), id.to_string()))
                .collect(),
        ))
        .unwrap();
    assert_eq!(engine.instance(inst).unwrap().compensable.iter().count(), 1);
    assert_eq!(complete_all(&mut engine, "next"), 1);
    assert_eq!(
        complete_all(&mut engine, "cancel"),
        1,
        "the migrated plain subscription's handler runs exactly once"
    );
    assert!(engine.is_completed(inst));
}

/// #2720 review: a LEGACY subscription (recorded before
/// `multi_instance_body` existed, decoding `None`) of a completed plain
/// activity migrated onto a multi-instance activity resolves its shape
/// against the SOURCE model at migration time, so the targeted throw still
/// runs its handler exactly once.
#[test]
fn legacy_plain_subscription_migrated_to_multi_instance_still_compensates_once() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(migration_shape("src", false)))
        .unwrap();
    let target_key = engine
        .apply_command(Command::DeployProcess(migration_shape("dst", true)))
        .unwrap()
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .unwrap();
    let inst = engine
        .apply_command(Command::create_instance("src"))
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap();
    assert_eq!(complete_all(&mut engine, "book"), 1);
    // Simulate a pre-flag record.
    let instance = engine.state.instances.get_mut(&inst).unwrap();
    let legacy: Vec<_> = instance
        .compensable
        .iter()
        .cloned()
        .map(|mut c| {
            c.multi_instance_body = None;
            c
        })
        .collect();
    instance.compensable = legacy.into();
    engine
        .apply_command(Command::migrate_instance(
            inst,
            target_key,
            ["task", "comp", "cancel", "next", "throw"]
                .iter()
                .map(|id| (id.to_string(), id.to_string()))
                .collect(),
        ))
        .unwrap();
    assert_eq!(complete_all(&mut engine, "next"), 1);
    assert_eq!(
        complete_all(&mut engine, "cancel"),
        1,
        "the migrated legacy plain subscription's handler runs exactly once"
    );
    assert!(engine.is_completed(inst));
}
