//! CI serde-drift guard for the snapshot/event on-disk shape (issue #1069, L3
//! of the snapshot-durability epic #1067; incident #1065).
//!
//! # What this guards
//!
//! The engine persists two serde-derived shapes that a later build must be able
//! to read back off disk:
//!
//! * [`EngineSnapshot`] / [`State`] — the snapshot graph
//!   (`engine-core/src/engine/memory.rs`), written into the versioned snapshot
//!   envelope introduced by L2 (#1068).
//! * [`Event`] — the event frame (`engine-core/src/event.rs`). Migration-by-replay
//!   (#1071) replays the journal under new code, so a silent drift in the event
//!   frame breaks replay exactly as badly as a snapshot drift.
//!
//! This is the engine-core analogue of the read-model's
//! `schema_edit_requires_version_bump` (`read-model/src/store.rs`), which pins
//! `SCHEMA` to a checked-in fingerprint tied to `SCHEMA_VERSION`. Here we use the
//! **golden-sample** approach instead of a hash: a representative snapshot and a
//! representative event journal are serialized and checked in byte-for-byte. The
//! samples double as the cross-version corpus that #1070 (replay tests) and
//! #1071 (replay-migrator) consume — see [`README`](fixtures/golden/README.md).
//!
//! # How it ties to the version
//!
//! The golden filenames embed [`SNAPSHOT_FORMAT_VERSION`] (from L2, #1068):
//! `engine_snapshot.v{N}.json` / `event_corpus.v{N}.json`. So the guard asserts
//! the *current* build's serialized shape still matches the golden recorded **at
//! the current version**. Any shape change to `EngineSnapshot`, `State` or
//! `Event` changes the serialized bytes and fails this test, forcing a human
//! decision at the drift point (the guard does not — and cannot — *prove*
//! serde-json compatibility; an added `#[serde(default)]` field is compatible, a
//! rename is not. Its job is to make the change impossible to land silently).
//!
//! # CRITICAL: `--features serde`
//!
//! The `Event`/`EngineSnapshot` serde derives are feature-gated
//! (`cfg_attr(feature = "serde", ...)`). Without the feature the types do not
//! derive `Serialize`/`Deserialize`, this whole file compiles to nothing, and
//! the guard is **inert** (silently passing). The `engine-core (clippy + test)`
//! CI job therefore runs with `--features serde`; downstream tasks (#1070/#1071)
//! reuse that job and do not re-add the flag.
//!
//! # Regenerating the goldens
//!
//! When you make a *deliberate, compatible* change to the shape (or you have
//! bumped [`SNAPSHOT_FORMAT_VERSION`] and need the new `vN` corpus), regenerate
//! the fixtures deterministically:
//!
//! ```sh
//! UPDATE_GOLDEN=1 cargo test --features serde --test golden_serde_drift
//! ```
//!
//! then review the diff and commit it. Never edit the JSON by hand.

#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples); the production deny-unwrap gate (#1357) applies to the library crate only"
)]
#![allow(
    clippy::disallowed_methods,
    reason = "non-production target: the apply-path purity lint (#1663) does not govern test/example harness I/O"
)]
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[path = "../examples/determinism/compare.rs"]
#[allow(dead_code)]
mod determinism_compare;
#[path = "../examples/determinism/corpus.rs"]
#[allow(dead_code)]
mod determinism_corpus;

use nanobpmn_engine_core::staged_output::StagedToken;
use nanobpmn_engine_core::{
    ActivateElementInstruction, AncestorScopeInstruction, Command, Engine, EngineSnapshot, Event,
    ExecutionListener, IoMapping, ListenerEventType, Mapping, MessageStartCorrelation,
    MigratedChildInstance, MigratedCompensationSubscription, MigratedElementInstance,
    MigratedSubscription, MigratedSubscriptionTrigger, MoveInstruction, MoveSource, ProcessBuilder,
    ProcessDefinition, SubscriptionMigrationAction, Value, VariableInstruction,
    SNAPSHOT_FORMAT_VERSION,
};

/// Directory holding the checked-in golden corpus, relative to the crate root.
const GOLDEN_SUBDIR: &str = "tests/fixtures/golden";

/// Absolute path to a golden fixture file by name.
fn golden_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(GOLDEN_SUBDIR)
        .join(name)
}

/// The version-pinned golden filenames. Bumping [`SNAPSHOT_FORMAT_VERSION`]
/// (declaring a breaking payload change, per L2 #1068) points the guard at a
/// fresh `vN` file — the author must regenerate it, while the prior `vN-1`
/// corpus stays checked in for #1071's cross-version replay-migrator.
fn snapshot_golden_name() -> String {
    format!("engine_snapshot.v{SNAPSHOT_FORMAT_VERSION}.json")
}
fn event_corpus_golden_name() -> String {
    format!("event_corpus.v{SNAPSHOT_FORMAT_VERSION}.json")
}
fn event_witnesses_golden_name() -> String {
    format!("event_witnesses.v{SNAPSHOT_FORMAT_VERSION}.json")
}
fn command_shapes_golden_name() -> String {
    format!("command_shapes.v{SNAPSHOT_FORMAT_VERSION}.json")
}
fn event_shapes_golden_name() -> String {
    format!("event_shapes.v{SNAPSHOT_FORMAT_VERSION}.json")
}

/// Serialize `value` to a **canonical**, deterministic, human-readable JSON
/// string: routed through [`serde_json::Value`] (whose object is a `BTreeMap`,
/// so every object's keys are emitted in sorted order regardless of the source
/// (pre-#1662) `HashMap`'s per-process iteration order) and pretty-printed with a trailing
/// newline. The scenario in [`build_golden_corpus`] is deliberately kept so that
/// every set-valued (pre-#1662 `HashSet`, now `BTreeSet`) field holds at most one element, so the only
/// remaining source of non-determinism — array order — cannot bite.
fn canonical_json<T: serde::Serialize>(value: &T) -> String {
    let canonical: serde_json::Value =
        serde_json::to_value(value).expect("value serializes to serde_json::Value");
    let mut s = serde_json::to_string_pretty(&canonical).expect("canonical value pretty-prints");
    s.push('\n');
    s
}

/// Assert `actual` matches the checked-in golden at `name`, OR (when
/// `UPDATE_GOLDEN` is set in the environment) overwrite the golden with `actual`
/// so the author can review + commit the refresh. The failure message spells out
/// the author's two options, mirroring the SQL drift guard's ethos (#831).
fn assert_or_update_golden(name: &str, actual: &str) {
    let path = golden_path(name);
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create golden dir");
        }
        std::fs::write(&path, actual).unwrap_or_else(|e| panic!("write golden {name}: {e}"));
        eprintln!("UPDATE_GOLDEN: refreshed {}", path.display());
        return;
    }

    let expected = std::fs::read_to_string(&path).unwrap_or_else(|e| {
        panic!(
            "cannot read golden fixture {}: {e}\n\
             If you are establishing a NEW version's corpus (you just bumped \
             SNAPSHOT_FORMAT_VERSION to {SNAPSHOT_FORMAT_VERSION}), generate it with:\n    \
             UPDATE_GOLDEN=1 cargo test --features serde --test golden_serde_drift",
            path.display()
        )
    });

    assert_eq!(
        actual, expected,
        "\n\n\
         ============================================================================\n\
         SERDE DRIFT DETECTED in the persisted snapshot/event shape ({name}).\n\
         ============================================================================\n\
         The serialized form of EngineSnapshot / State / Event no longer matches the\n\
         golden recorded at SNAPSHOT_FORMAT_VERSION = {SNAPSHOT_FORMAT_VERSION}. An\n\
         incompatible on-disk format must never reach a production restart, so this\n\
         change cannot land until you make an explicit decision:\n\
         \n\
         (1) BREAKING change (a field/variant rename, retag, type change or reorder —\n\
             anything serde's additive `#[serde(default)]` forward-compat does NOT\n\
             rescue): bump SNAPSHOT_FORMAT_VERSION in engine-core/src/engine/memory.rs,\n\
             then regenerate the new-version corpus with\n\
                 UPDATE_GOLDEN=1 cargo test --features serde --test golden_serde_drift\n\
             and ensure #1071's replay-migrator handles the old->new transition.\n\
         \n\
         (2) ADDITIVE / COMPATIBLE change (e.g. a new field carrying\n\
             `#[serde(default)]`, so old on-disk data still deserializes): keep the\n\
             version, refresh the golden in place with\n\
                 UPDATE_GOLDEN=1 cargo test --features serde --test golden_serde_drift\n\
             and confirm in review the change really is backward-compatible.\n\
         ============================================================================\n"
    );
}

/// Build the deterministic golden corpus: a representative engine driven through
/// a realistic-but-controlled journal, returning the resulting snapshot and the
/// full ordered event journal.
///
/// Determinism contract (so the serialized bytes are stable across processes):
/// the scenario keeps every (pre-#1662 `HashSet`, now `BTreeSet`)-valued `State` field to at most one
/// element — at snapshot time no job is left in the `Activated` set and each
/// instance owns at most one job — so the only non-`HashMap` collections that
/// serialize to JSON arrays are trivially ordered. All `HashMap`s are canonically
/// key-sorted by [`canonical_json`]. Do not add multi-job instances or leave
/// several jobs activated here without re-checking cross-process stability.
fn build_golden_corpus() -> (EngineSnapshot, Vec<Event>) {
    // Fixed logical clock so `now`, timers and any timestamped events are stable.
    const T0: u64 = 1_700_000_000_000;

    let mut journal: Vec<Event> = Vec::new();
    let mut engine = Engine::new();

    // A linear process with a single service task emitting `payment` jobs.
    let payment: ProcessDefinition = ProcessBuilder::new("order")
        .start_event("start")
        .service_task("charge", "payment")
        .end_event("end")
        .connect("start", "charge")
        .connect("charge", "end")
        .build()
        .expect("build order process");

    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(payment), T0)
            .expect("deploy order"),
    );

    // An inclusive-gateway (OR split/join) witness process. Deployed but never
    // instantiated: its only purpose is to embed an `ElementKind::InclusiveGateway`
    // — plus a condition-routed default flow — in the snapshot's persisted process
    // definitions, so the checked-in golden pins that variant's serialized bytes.
    // Without a witness here the #1069 drift guard would stay green if a field were
    // added to (or the tag of) `InclusiveGateway` changed, exactly the variant-
    // exhaustiveness blind spot `snapshot_forward_compat.rs` documents.
    let review: ProcessDefinition = ProcessBuilder::new("review")
        .start_event("s")
        .inclusive_gateway("split")
        .service_task("audit", "audit")
        .service_task("notify", "notify")
        .inclusive_gateway("join")
        .end_event("e")
        .connect("s", "split")
        .connect_when("split", "audit", "= risk > 10")
        .connect_default("split", "notify")
        .connect("audit", "join")
        .connect("notify", "join")
        .connect("join", "e")
        .build()
        .expect("build review process");

    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(review), T0)
            .expect("deploy review"),
    );

    // A receive-task witness process (#2751). Deployed but never instantiated:
    // it embeds `ElementKind::ReceiveTask` (with its `message_name` and
    // `correlation_key` fields) in the snapshot's persisted process definitions
    // and in the journal's `ProcessDeployed` event, so the drift guard pins the
    // variant's serialized tag and fields.
    let receive: ProcessDefinition = ProcessBuilder::new("await-payment")
        .start_event("s")
        .receive_task("wait", "payment-received", "= orderId")
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("build receive-task process");

    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(receive), T0)
            .expect("deploy receive-task process"),
    );

    // An escalation witness process. Deployed but never instantiated: its only
    // purpose is to embed `ElementKind::EscalationThrowEvent` and BOTH flavours
    // of `ElementKind::EscalationBoundaryEvent` — interrupting (`true`) and the
    // non-interrupting default (`false`) — in the snapshot's persisted process
    // definitions, so the checked-in golden pins their serialized tags/fields,
    // including the `interrupting` bool. Without a witness here the #1069 drift
    // guard would stay green if a field were added to (or the tag of) either
    // escalation variant changed — exactly the variant-exhaustiveness blind spot
    // `snapshot_forward_compat.rs` documents (#1173).
    let escalation: ProcessDefinition = ProcessBuilder::new("escalate")
        .start_event("s")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .escalation_throw_event("throw", "OVERLOAD")
        .contained_in("throw", "sub")
        .end_event("sub_end")
        .contained_in("sub_end", "sub")
        .escalation_boundary_event("b_int", "sub", "OVERLOAD")
        .non_interrupting_escalation_boundary_event("b_non", "sub", "")
        .end_event("e")
        .end_event("h_int")
        .end_event("h_non")
        .connect("s", "sub")
        .connect("sub_start", "throw")
        .connect("throw", "sub_end")
        .connect("sub", "e")
        .connect("b_int", "h_int")
        .connect("b_non", "h_non")
        .build()
        .expect("build escalation process");

    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(escalation), T0)
            .expect("deploy escalation"),
    );

    // An error-end-event witness process. Deployed but never instantiated: its
    // only purpose is to embed `ElementKind::ErrorEndEvent` in the snapshot's
    // persisted process definitions, so the checked-in golden pins its
    // serialized tag/fields. Without a witness here the #1069 drift guard would
    // stay green if a field were added to (or the tag of) the variant changed —
    // exactly the variant-exhaustiveness blind spot
    // `snapshot_forward_compat.rs` documents (#1592).
    let error_end: ProcessDefinition = ProcessBuilder::new("error_end")
        .start_event("s")
        .error_end_event("err_end", "E1")
        .connect("s", "err_end")
        .build()
        .expect("build error-end process");

    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(error_end), T0)
            .expect("deploy error end"),
    );

    // Instance A: created with variables, its one job activated + completed, so
    // it walks the full lifecycle to a retained-terminal instance. Leaves the
    // `Activated` set empty again (the job completed).
    let mut vars_a = BTreeMap::new();
    vars_a.insert("amount".to_string(), Value::Int(4200));
    vars_a.insert("currency".to_string(), Value::Str("EUR".to_string()));
    journal.extend(
        engine
            .apply_command_at(Command::create_instance_with("order", vars_a), T0 + 1)
            .expect("create instance A"),
    );
    // Drive activation through the Command (not the `activate_jobs` helper, which
    // discards the journal events) so the emitted `Event::JobActivated` lands in
    // the corpus — keeping it a faithful, replayable journal for #1070/#1071.
    let activated_a = engine
        .apply_command_at(
            Command::activate_jobs_by_key(
                engine.select_activatable_job_keys("payment", 1, T0 + 2, false),
                "worker-1",
                30_000,
                T0 + 2,
                Default::default(),
            ),
            T0 + 2,
        )
        .expect("activate job A");
    let job_a = activated_a
        .iter()
        .find_map(|e| match e {
            Event::JobActivated { job_key, .. } => Some(*job_key),
            _ => None,
        })
        .expect("instance A job was activated");
    journal.extend(activated_a);
    // A transient failure with retries left, then a re-activation: pins the
    // `JobFailed` frame (incl. its additive `worker` / `error_message` fields,
    // #959 / #1327) — previously absent from the corpus, so a field added to it
    // slipped past this guard.
    journal.extend(
        engine
            .apply_command_at(
                Command::fail_job(job_a, 2, "transient: upstream 503"),
                T0 + 2,
            )
            .expect("fail job A"),
    );
    journal.extend(
        engine
            .apply_command_at(
                Command::activate_jobs_by_key(
                    engine.select_activatable_job_keys("payment", 1, T0 + 2, false),
                    "worker-1",
                    30_000,
                    T0 + 2,
                    Default::default(),
                ),
                T0 + 2,
            )
            .expect("re-activate job A"),
    );
    let mut result_a = BTreeMap::new();
    result_a.insert("approved".to_string(), Value::Bool(true));
    // The completion assigns a Camunda 8.10 business id to root instance A,
    // pinning the additive `ProcessInstanceBusinessIdAssigned` frame and the
    // snapshot's assigned `business_id`.
    journal.extend(
        engine
            .apply_command_at(
                Command::complete_job_with(job_a, result_a)
                    .with_business_id(Some("order-A".to_string())),
                T0 + 3,
            )
            .expect("complete job A"),
    );

    // Instance B: created and left parked on its (created, NOT activated) job —
    // the live working set. One job, not in the `Activated` set.
    let mut vars_b = BTreeMap::new();
    vars_b.insert("amount".to_string(), Value::Int(999));
    let created_b = engine
        .apply_command_at(Command::create_instance_with("order", vars_b), T0 + 4)
        .expect("create instance B");
    let instance_b = created_b
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("instance B was created");
    journal.extend(created_b);

    // Instance B is suspended, resumed, then suspended again (Camunda-parity
    // suspend/resume). This exercises both the additive `ProcessInstanceSuspended`
    // and `ProcessInstanceResumed` event frames and leaves a currently-suspended
    // instance in the snapshot (its `suspended_at` carries the last instant), so
    // the golden corpus pins the replay shape of both.
    journal.extend(
        engine
            .apply_command_at(Command::suspend_instance(instance_b), T0 + 5)
            .expect("suspend instance B"),
    );
    journal.extend(
        engine
            .apply_command_at(Command::resume_instance(instance_b), T0 + 6)
            .expect("resume instance B"),
    );
    journal.extend(
        engine
            .apply_command_at(Command::suspend_instance(instance_b), T0 + 7)
            .expect("re-suspend instance B"),
    );

    // Parallel-join witnesses (#1233). `dup` joins two distinct flows between
    // the same pair of elements and completes at once, pinning
    // `ParallelJoinTokenArrived.flow` (ordinals 0 and 1) and
    // `ParallelJoinFired`. `sync` parks half-open on its one job, pinning a
    // non-empty `join_flow_arrivals` in the snapshot.
    let dup: ProcessDefinition = ProcessBuilder::new("dup")
        .start_event("s")
        .parallel_gateway("fork")
        .parallel_gateway("join")
        .end_event("e")
        .connect("s", "fork")
        .connect("fork", "join")
        .connect("fork", "join")
        .connect("join", "e")
        .build()
        .expect("build dup process");
    let sync: ProcessDefinition = ProcessBuilder::new("sync")
        .start_event("s")
        .parallel_gateway("fork")
        .service_task("t", "sync-task")
        .parallel_gateway("join")
        .end_event("e")
        .connect("s", "fork")
        .connect("fork", "t")
        .connect("fork", "join")
        .connect("t", "join")
        .connect("join", "e")
        .build()
        .expect("build sync process");
    for (def, at) in [(dup, T0 + 8), (sync, T0 + 8)] {
        journal.extend(
            engine
                .apply_command_at(Command::DeployProcess(def), at)
                .expect("deploy join witness"),
        );
    }
    for (id, at) in [("dup", T0 + 9), ("sync", T0 + 10)] {
        journal.extend(
            engine
                .apply_command_at(Command::create_instance(id), at)
                .expect("create join witness instance"),
        );
    }

    // Compensation witness (#897): a compensable activity whose throw has fired
    // and is parked on its handler — which rests on an IO-mapping incident, so
    // the wait (with `pending_handler_keys`, the handler-instance ->
    // throw-instance binding) is live in the snapshot and the journal pins the
    // `CompensationTriggered` `handler_instance_keys` frame: the exact shapes
    // #897 made additive, so a later field/tag change to them cannot slip past
    // the drift guard. The handler parks WITHOUT a job (its job is never
    // created behind the activation incident), and `book` is a pass-through
    // task (no job either), keeping the one-job-per-instance determinism
    // contract (`jobs_by_instance` was a `HashSet` before #1662; a job's serialized order in
    // a two-job instance would be nondeterministic).
    let trip: ProcessDefinition = ProcessBuilder::new("trip")
        .start_event("s")
        .task("book")
        .compensation_boundary_event("book-comp", "book", "cancel")
        .service_task("cancel", "cancel-job")
        .with_io(
            "cancel",
            IoMapping {
                inputs: vec![Mapping {
                    source: "= missing_var".to_string(),
                    target: "mapped".to_string(),
                }],
                outputs: vec![],
            },
        )
        .compensation_throw_event("throw")
        .end_event("done")
        .connect("s", "book")
        .connect("book", "throw")
        .connect("throw", "done")
        .build()
        .expect("build trip process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(trip), T0 + 10)
            .expect("deploy trip"),
    );
    // Creating the instance drives `book` (pass-through) to completion, which
    // records its compensation subscription and fires the throw; the handler
    // activates and parks on its input-mapping incident, leaving the throw's
    // wait live. No job is ever created on this instance.
    journal.extend(
        engine
            .apply_command_at(Command::create_instance("trip"), T0 + 11)
            .expect("create trip instance"),
    );

    // Whole-scope compensation witness (#901): a compensable activity nested in
    // a sub-process, so the sub-process's completion records its handlerless
    // **scope subscription** (`scope_subscription: true`) and the root throw's
    // trigger pins the `CompensationTriggered` `scope_subscriptions` frame. The
    // handler parks on an input-mapping incident (like `trip` above), leaving
    // the wait — with `pending_scope_subscriptions` — live in the snapshot, so
    // a later field/tag change to the #901 additive shapes cannot slip past the
    // drift guard. `book` is a pass-through task, keeping the
    // one-job-per-instance determinism contract.
    let whole: ProcessDefinition = ProcessBuilder::new("whole")
        .start_event("s")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .task("book")
        .contained_in("book", "sub")
        .compensation_boundary_event("book-comp", "book", "cancel")
        .contained_in("book-comp", "sub")
        .service_task("cancel", "whole-cancel-job")
        .contained_in("cancel", "sub")
        .with_io(
            "cancel",
            IoMapping {
                inputs: vec![Mapping {
                    source: "= missing_var".to_string(),
                    target: "mapped".to_string(),
                }],
                outputs: vec![],
            },
        )
        .end_event("sub_end")
        .contained_in("sub_end", "sub")
        .compensation_throw_event("throw")
        .end_event("done")
        .connect("s", "sub")
        .connect("sub_start", "book")
        .connect("book", "sub_end")
        .connect("sub", "throw")
        .connect("throw", "done")
        .build()
        .expect("build whole-scope compensation process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(whole), T0 + 12)
            .expect("deploy whole"),
    );
    // Creating the instance drives `book` to completion inside `sub` (recording
    // its boundary subscription), drains `sub` (recording its scope
    // subscription), and fires the root throw, which consumes BOTH and
    // activates the handler — parked on its input-mapping incident, leaving the
    // throw's wait (with the scope subscription) live.
    journal.extend(
        engine
            .apply_command_at(Command::create_instance("whole"), T0 + 13)
            .expect("create whole instance"),
    );
    // Whole-scope compensation that DRAINS (#901): the same nested shape with
    // pass-through `task`s (no job, no incident), so the handler completes in
    // the creating command and the journal pins the persisted
    // `CompensationScopeSubscriptionCompleted` frame end-to-end.
    let whole_done: ProcessDefinition = ProcessBuilder::new("whole-done")
        .start_event("s")
        .sub_process("sub", "sub_start")
        .start_event("sub_start")
        .contained_in("sub_start", "sub")
        .task("book")
        .contained_in("book", "sub")
        .compensation_boundary_event("book-comp", "book", "cancel")
        .contained_in("book-comp", "sub")
        .task("cancel")
        .contained_in("cancel", "sub")
        .end_event("sub_end")
        .contained_in("sub_end", "sub")
        .compensation_throw_event("throw")
        .end_event("done")
        .connect("s", "sub")
        .connect("sub_start", "book")
        .connect("book", "sub_end")
        .connect("sub", "throw")
        .connect("throw", "done")
        .build()
        .expect("build draining whole-scope compensation process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(whole_done), T0 + 14)
            .expect("deploy whole-done"),
    );
    let drained = engine
        .apply_command_at(Command::create_instance("whole-done"), T0 + 15)
        .expect("create whole-done instance");
    assert!(
        drained
            .iter()
            .any(|e| matches!(e, Event::CompensationScopeSubscriptionCompleted { .. })),
        "the draining whole-scope witness must journal the scope-subscription completion"
    );
    journal.extend(drained);

    // Decision-evaluation witnesses (#1292): pin `DecisionEvaluated` (its
    // `decision_evaluation_key`, `failure`, and each evaluated decision's
    // `decision_key`/`decision_version`) across a successful businessRuleTask,
    // a failed one (FAILED evaluation ahead of its incident) and a standalone
    // `EvaluateDecision`, plus the deployed-decision snapshot state.
    let drg = nanobpmn_engine_core::dmn::parse_dmn(
        r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="greet" name="greet">
      <decision id="base" name="Base">
        <literalExpression id="bl"><text>"b"</text></literalExpression>
      </decision>
      <decision id="root" name="Root">
        <informationRequirement id="ir"><requiredDecision href="#base" /></informationRequirement>
        <decisionTable hitPolicy="UNIQUE">
          <input id="ri"><inputExpression id="re" typeRef="string"><text>lang</text></inputExpression></input>
          <output id="ro" name="result" typeRef="string" />
          <rule id="r1"><inputEntry id="rie1"><text>"xx"</text></inputEntry>
            <outputEntry id="roe1"><text>"a"</text></outputEntry></rule>
          <rule id="r2"><inputEntry id="rie2"><text>"xx"</text></inputEntry>
            <outputEntry id="roe2"><text>"b"</text></outputEntry></rule>
          <rule id="r3"><inputEntry id="rie3"><text>not("xx")</text></inputEntry>
            <outputEntry id="roe3"><text>base</text></outputEntry></rule>
        </decisionTable>
      </decision>
    </definitions>"##,
    )
    .expect("parse decision witness DRG");
    let decide: ProcessDefinition = ProcessBuilder::new("decide")
        .start_event("s")
        .business_rule_task("brt", "root", Some("out".to_string()))
        .end_event("e")
        .connect("s", "brt")
        .connect("brt", "e")
        .build()
        .expect("build decide process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployDecisionRequirements(vec![drg]), T0 + 11)
            .expect("deploy decision witness DRG"),
    );
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(decide), T0 + 11)
            .expect("deploy decide process"),
    );
    for (lang, at) in [("de", T0 + 12), ("xx", T0 + 13)] {
        let mut vars = BTreeMap::new();
        vars.insert("lang".to_string(), Value::Str(lang.to_string()));
        journal.extend(
            engine
                .apply_command_at(Command::create_instance_with("decide", vars), at)
                .expect("create decide instance"),
        );
    }
    let mut vars = BTreeMap::new();
    vars.insert("lang".to_string(), Value::Str("en".to_string()));
    journal.extend(
        engine
            .apply_command_at(
                Command::EvaluateDecision {
                    decision: nanobpmn_engine_core::DecisionReference::Id("root".to_string()),
                    variables: vars,
                },
                T0 + 14,
            )
            .expect("standalone evaluation"),
    );

    // Thrown-job-error witness (#1327): instance C's job is activated and throws
    // an uncaught business error, pinning the `JobErrorThrown` frame (incl. its
    // additive `worker` / `error_message` fields) and the incident it raises.
    journal.extend(
        engine
            .apply_command_at(Command::create_instance("order"), T0 + 15)
            .expect("create instance C"),
    );
    let activated_c = engine
        .apply_command_at(
            Command::activate_jobs_by_key(
                engine.select_activatable_job_keys("payment", 1, T0 + 16, false),
                "worker-3",
                30_000,
                T0 + 16,
                Default::default(),
            ),
            T0 + 16,
        )
        .expect("activate job C");
    let job_c = activated_c
        .iter()
        .find_map(|e| match e {
            Event::JobActivated { job_key, .. } => Some(*job_key),
            _ => None,
        })
        .expect("instance C job was activated");
    journal.extend(activated_c);
    journal.extend(
        engine
            .apply_command_at(
                Command::throw_job_error(job_c, "CARD_DECLINED", "card declined"),
                T0 + 17,
            )
            .expect("throw job C error"),
    );

    // Migration witness (#1374): instance D (waiting on `charge`) is migrated
    // onto `order-v2`, pinning a real, replayable `ProcessInstanceMigrated`
    // frame incl. its additive `migrated_flow_scopes` / `subscriptions` /
    // `child_instances`. No modify step here: a modification that re-activates
    // `charge` leaves a second (canceled) job on D, and `jobs_by_instance` is a
    // `HashSet` before #1662 — that would break the one-job-per-instance determinism
    // contract above. The populated modify shape is pinned by
    // `build_event_witnesses` instead.
    let created_d = engine
        .apply_command_at(Command::create_instance("order"), T0 + 18)
        .expect("create instance D");
    let inst_d = created_d
        .iter()
        .find_map(|e| e.instance_key())
        .expect("instance D key");
    journal.extend(created_d);
    let order_v2: ProcessDefinition = ProcessBuilder::new("order-v2")
        .start_event("start")
        .service_task("charge2", "payment")
        .end_event("end")
        .connect("start", "charge2")
        .connect("charge2", "end")
        .build()
        .expect("build order-v2 process");
    let deployed_v2 = engine
        .apply_command_at(Command::DeployProcess(order_v2), T0 + 20)
        .expect("deploy order-v2");
    let v2_key = deployed_v2
        .iter()
        .find_map(|e| match e {
            Event::ProcessDeployed {
                process_definition_key,
                ..
            } => Some(*process_definition_key),
            _ => None,
        })
        .expect("order-v2 definition key");
    journal.extend(deployed_v2);
    journal.extend(
        engine
            .apply_command_at(
                Command::migrate_instance(
                    inst_d,
                    v2_key,
                    vec![("charge".to_string(), "charge2".to_string())],
                ),
                T0 + 21,
            )
            .expect("migrate instance D"),
    );

    // Off-heap-orphan incident witness (#1384): instance E is quarantined via the
    // host-injected `QuarantineOffheapOrphan` command, pinning the
    // `IncidentKind::VariablesLost` frame (and the command's own frame, had it been
    // journaled) so a silent drift in either is caught. The engine does not model
    // the spill tier, so the command is applied directly to a live instance — the
    // same frame the storage layer emits for a real orphan.
    let created_e = engine
        .apply_command_at(Command::create_instance("order"), T0 + 22)
        .expect("create instance E");
    let inst_e = created_e
        .iter()
        .find_map(|e| e.instance_key())
        .expect("instance E key");
    journal.extend(created_e);
    journal.extend(
        engine
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: inst_e,
                    stamp: None,
                },
                T0 + 23,
            )
            .expect("quarantine instance E"),
    );

    // Off-heap-orphan settlement witnesses (#1608): instance F is quarantined
    // through a STAMPED (nonzero-episode) command, so the snapshot's
    // `settled_orphan_episodes` is nonempty; instance G's stamp goes stale in
    // flight (an unrelated mint advances the allocator before it applies), so
    // it applies SUPERSEDED and `pending_orphan_supersedes` is nonempty. Both
    // maps are omitted when empty, so without these witnesses the golden
    // snapshot (and the previous-release vocabulary derived from it) would
    // never carry them.
    let orphan_instance = |engine: &mut Engine, journal: &mut Vec<Event>, at: u64, label: &str| {
        let created = engine
            .apply_command_at(Command::create_instance("order"), at)
            .unwrap_or_else(|e| panic!("create instance {label}: {e:?}"));
        let key = created
            .iter()
            .find_map(|e| e.instance_key())
            .unwrap_or_else(|| panic!("instance {label} key"));
        journal.extend(created);
        key
    };
    let inst_f = orphan_instance(&mut engine, &mut journal, T0 + 24, "F");
    let inst_g = orphan_instance(&mut engine, &mut journal, T0 + 25, "G");
    let stamp_f = engine
        .orphan_incident_stamp(inst_f, nanobpmn_engine_core::OrphanKind::Resident)
        .expect("stamp instance F");
    journal.extend(
        engine
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: inst_f,
                    stamp: Some(stamp_f),
                },
                T0 + 26,
            )
            .expect("quarantine instance F"),
    );
    let stamp_g = engine
        .orphan_incident_stamp(inst_g, nanobpmn_engine_core::OrphanKind::Cold)
        .expect("stamp instance G");
    let _ = orphan_instance(
        &mut engine,
        &mut journal,
        T0 + 27,
        "H (advances the allocator)",
    );
    let superseded = engine
        .apply_command_at(
            Command::QuarantineOffheapOrphan {
                instance_key: inst_g,
                stamp: Some(stamp_g),
            },
            T0 + 28,
        )
        .expect("quarantine instance G");
    assert!(
        superseded
            .iter()
            .any(|e| matches!(e, Event::OrphanStampSuperseded { .. })),
        "instance G's stale stamp must apply superseded"
    );
    journal.extend(superseded);
    // Terminal-tombstone witness (#1608 review): instance I is quarantined
    // through a stamped command, then its job completes (driving the instance
    // to completion) while the loss tombstone is still live, so the snapshot
    // pins the tombstone's additive `terminal` flag (omitted when `false`, so
    // otherwise never serialized).
    let inst_i = orphan_instance(&mut engine, &mut journal, T0 + 29, "I");
    let stamp_i = engine
        .orphan_incident_stamp(inst_i, nanobpmn_engine_core::OrphanKind::Resident)
        .expect("stamp instance I");
    journal.extend(
        engine
            .apply_command_at(
                Command::QuarantineOffheapOrphan {
                    instance_key: inst_i,
                    stamp: Some(stamp_i),
                },
                T0 + 30,
            )
            .expect("quarantine instance I"),
    );
    let job_i = engine
        .snapshot()
        .state
        .jobs_by_instance
        .get(&inst_i)
        .and_then(|jobs| jobs.iter().next().copied())
        .expect("instance I job");
    journal.extend(
        engine
            .apply_command_at(
                Command::activate_jobs_by_key(
                    vec![job_i],
                    "worker-1",
                    30_000,
                    T0 + 31,
                    Default::default(),
                ),
                T0 + 31,
            )
            .expect("activate job I"),
    );
    journal.extend(
        engine
            .apply_command_at(Command::complete_job(job_i), T0 + 31)
            .expect("complete job I"),
    );
    {
        let state = &engine.snapshot().state;
        assert!(state.settled_orphan_episodes.contains_key(&inst_f));
        assert!(state.pending_orphan_supersedes.contains_key(&inst_g));
        assert!(
            state
                .variables_lost_quarantined
                .get(&inst_i)
                .is_some_and(|t| t.terminal),
            "instance I's live tombstone must carry `terminal: true`"
        );
    }

    // Terminal user-task witness (#3026 review): a user task created and then
    // completed, so the snapshot's retained `user_tasks` entry carries the
    // additive `terminal_at` instant. Without it every snapshot golden had an
    // empty `user_tasks` map and the additive-field vocabulary never recorded
    // `$.terminal_at`, so a previous-release comparison could not normalize it.
    let approval: ProcessDefinition = ProcessBuilder::new("approval")
        .start_event("s")
        .user_task("review")
        .end_event("e")
        .connect("s", "review")
        .connect("review", "e")
        .build()
        .expect("build approval process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(approval), T0 + 32)
            .expect("deploy approval"),
    );
    let created_ut = engine
        .apply_command_at(Command::create_instance("approval"), T0 + 33)
        .expect("create approval instance");
    let user_task_key = created_ut
        .iter()
        .find_map(|e| match e {
            Event::UserTaskCreated { user_task_key, .. } => Some(*user_task_key),
            _ => None,
        })
        .expect("approval user task was created");
    journal.extend(created_ut);
    journal.extend(
        engine
            .apply_command_at(Command::complete_user_task(user_task_key), T0 + 34)
            .expect("complete approval user task"),
    );
    assert!(
        engine
            .snapshot()
            .state
            .user_tasks
            .values()
            .any(|t| t.terminal_at.is_some()),
        "the completed user task must be retained with its `terminal_at`"
    );

    // Event sub-process held-payload witness (#1555): a non-interrupting
    // message event sub-process whose start event carries an output mapping and
    // whose CONTAINER has a `start` execution listener. The correlated payload is
    // parked (`EventSubProcessPayloadHeld`) until the listener job completes —
    // which it never does here — so both the journal frame and the snapshot's
    // held-payload state are pinned by the goldens. The host waits on a TIMER
    // (not a job) so the instance owns exactly one job (the listener's): the
    // set-valued `jobs_by_instance` must stay single-element for the canonical
    // JSON to be deterministic (see `canonical_json`).
    let esp_xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                      xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
         <bpmn:message id="Msg" name="esp-msg">
           <bpmn:extensionElements><zeebe:subscription correlationKey="=orderId" /></bpmn:extensionElements>
         </bpmn:message>
         <bpmn:process id="esp-held" isExecutable="true">
           <bpmn:startEvent id="s" />
           <bpmn:intermediateCatchEvent id="work">
             <bpmn:timerEventDefinition><bpmn:timeDuration>PT1H</bpmn:timeDuration></bpmn:timerEventDefinition>
           </bpmn:intermediateCatchEvent>
           <bpmn:endEvent id="e" />
           <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="work" />
           <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="e" />
           <bpmn:subProcess id="esp" triggeredByEvent="true">
             <bpmn:extensionElements>
               <zeebe:executionListeners>
                 <zeebe:executionListener eventType="start" type="esp-gate" />
               </zeebe:executionListeners>
             </bpmn:extensionElements>
             <bpmn:startEvent id="esp_start" isInterrupting="false">
               <bpmn:extensionElements>
                 <zeebe:ioMapping><zeebe:output source="=payload" target="mapped" /></zeebe:ioMapping>
               </bpmn:extensionElements>
               <bpmn:messageEventDefinition messageRef="Msg" />
             </bpmn:startEvent>
             <bpmn:endEvent id="esp_end" />
             <bpmn:sequenceFlow id="ef1" sourceRef="esp_start" targetRef="esp_end" />
           </bpmn:subProcess>
         </bpmn:process>
       </bpmn:definitions>"#;
    let esp_def = nanobpmn_engine_core::bpmn::parse_bpmn(esp_xml)
        .expect("parse esp-held")
        .remove(0);
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(esp_def), T0 + 24)
            .expect("deploy esp-held"),
    );
    let mut esp_vars = BTreeMap::new();
    esp_vars.insert("orderId".to_string(), Value::Int(7));
    journal.extend(
        engine
            .apply_command_at(Command::create_instance_with("esp-held", esp_vars), T0 + 25)
            .expect("create esp-held instance"),
    );
    let mut payload = BTreeMap::new();
    payload.insert("payload".to_string(), Value::Int(42));
    let correlated = engine
        .apply_command_at(
            Command::CorrelateMessage {
                synchronous_correlation: false,
                message_name: "esp-msg".into(),
                correlation_key: "7".into(),
                variables: payload,
                business_id: None,
                message_key: None,
                time_to_live: None,
                message_id: None,
                deadline: None,
            },
            T0 + 26,
        )
        .expect("correlate esp-msg");
    assert!(
        correlated
            .iter()
            .any(|e| matches!(e, Event::EventSubProcessPayloadHeld { .. })),
        "the esp-held scenario must journal a held payload: {correlated:?}"
    );
    journal.extend(correlated);

    // #1657: cluster variables are replicated engine state — pin the
    // command-produced events AND their snapshot shape (kind + metadata).
    journal.extend(
        engine
            .apply_command_at(
                Command::CreateClusterVariable {
                    tenant_id: Some("<default>".to_string()),
                    name: "apiCfg".to_string(),
                    value: Value::Str("camunda.secrets.TOKEN".to_string()),
                    kind: nanobpmn_engine_core::ClusterVariableKind::SecretReference,
                    metadata: std::collections::BTreeMap::from([(
                        "owner".to_string(),
                        Value::Str("ops".to_string()),
                    )]),
                    distributed: false,
                    revision: 0,
                },
                T0 + 27,
            )
            .expect("create cluster variable"),
    );

    // Event-based gateway witness (#1676, #2004): two activations of ONE
    // gateway (a fork both of whose branches pass the merge) wait
    // independently, so the snapshot pins the gateway-owned
    // `gateway_subscriptions` (gateway element instance -> catch ids)
    // non-empty. Left waiting on its messages: no job, so the
    // one-job-per-instance determinism contract holds. The legacy
    // `ElementActivating.race` shape is pinned by the event witnesses.
    let twins: ProcessDefinition = ProcessBuilder::new("twins")
        .start_event("start")
        .parallel_gateway("fork")
        .exclusive_gateway("merge")
        .event_based_gateway("gw")
        .message_intermediate_catch_event("onM1", "M1", "=key")
        .message_intermediate_catch_event("onM2", "M2", "=key")
        .end_event("end")
        .connect("start", "fork")
        .connect("fork", "merge")
        .connect("fork", "merge")
        .connect("merge", "gw")
        .connect("gw", "onM1")
        .connect("gw", "onM2")
        .connect("onM1", "end")
        .connect("onM2", "end")
        .build()
        .expect("build twins process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(twins), T0 + 28)
            .expect("deploy twins"),
    );
    let mut twin_vars = BTreeMap::new();
    twin_vars.insert("key".to_string(), Value::Str("k".to_string()));
    let twin_created = engine
        .apply_command_at(Command::create_instance_with("twins", twin_vars), T0 + 29)
        .expect("create twins instance");
    // The witness must actually leave two gateways waiting — otherwise the
    // golden would pin an empty/default shape and the drift guard would stay
    // green if the field were dropped or renamed.
    let twin_inst = twin_created
        .iter()
        .find_map(|e| e.instance_key())
        .expect("twins instance key");
    journal.extend(twin_created);
    assert_eq!(
        engine
            .snapshot()
            .state
            .instances
            .get(&twin_inst)
            .map(|i| i.gateway_subscriptions.len()),
        Some(2),
        "the twins snapshot must persist two gateways' subscriptions"
    );

    // Pending gateway trigger witness (#2004): the gateway's message fired, so
    // `EventGatewayTriggered` recorded the winning catch on the gateway, but
    // the gateway is parked on its `end` execution listener (one created,
    // un-activated job), so the snapshot pins a non-empty `gateway_triggers`
    // (gateway element instance -> catch id + journaled catch key).
    let paused: ProcessDefinition = ProcessBuilder::new("paused_gw")
        .start_event("start")
        .event_based_gateway("gw")
        .message_intermediate_catch_event("onM1", "P1", "=key")
        .message_intermediate_catch_event("onM2", "P2", "=key")
        .end_event("end")
        .connect("start", "gw")
        .connect("gw", "onM1")
        .connect("gw", "onM2")
        .connect("onM1", "end")
        .connect("onM2", "end")
        .with_listeners(
            "gw",
            Vec::new(),
            vec![ExecutionListener {
                event_type: ListenerEventType::End,
                job_type: "gw-end-audit".to_string(),
                retries: None,
            }],
        )
        .build()
        .expect("build paused gateway process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(paused), T0 + 30)
            .expect("deploy paused gateway"),
    );
    let mut paused_vars = BTreeMap::new();
    paused_vars.insert("key".to_string(), Value::Str("p".to_string()));
    let paused_created = engine
        .apply_command_at(
            Command::create_instance_with("paused_gw", paused_vars),
            T0 + 31,
        )
        .expect("create paused gateway instance");
    let paused_inst = paused_created
        .iter()
        .find_map(|e| e.instance_key())
        .expect("paused gateway instance key");
    journal.extend(paused_created);
    journal.extend(
        engine
            .apply_command_at(Command::correlate_message("P1", "p"), T0 + 32)
            .expect("trigger the paused gateway"),
    );
    assert_eq!(
        engine
            .snapshot()
            .state
            .instances
            .get(&paused_inst)
            .map(|i| i.gateway_triggers.len()),
        Some(1),
        "the paused gateway snapshot must persist its pending trigger"
    );

    // Message-started instance witness (#2198): a publication starts the
    // instance through its message start event and the instance then waits on
    // a catch for the same message name, so the snapshot pins a non-`None`
    // `start_message_key` on both the instance and its subscription (and the
    // journal pins it on `MessageSubscriptionCreated`).
    let kicked: ProcessDefinition = ProcessBuilder::new("kicked")
        .message_start_event("ms", "kick")
        .message_intermediate_catch_event("await", "kick", "=orderId")
        .end_event("end")
        .connect("ms", "await")
        .connect("await", "end")
        .build()
        .expect("build message-started process");
    journal.extend(
        engine
            .apply_command_at(Command::DeployProcess(kicked), T0 + 33)
            .expect("deploy message-started process"),
    );
    let mut kick_vars = BTreeMap::new();
    kick_vars.insert("orderId".to_string(), Value::Str("o-1".to_string()));
    let kicked_events = engine
        .apply_command_at(
            Command::correlate_message_with("kick", "o-1", kick_vars),
            T0 + 34,
        )
        .expect("start the message-started instance");
    let kicked_inst = kicked_events
        .iter()
        .find_map(|e| match e {
            Event::MessageStartEventCorrelated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("the publication starts an instance");
    journal.extend(kicked_events);
    let kicked_snap = engine.snapshot();
    assert!(
        kicked_snap
            .state
            .instances
            .get(&kicked_inst)
            .is_some_and(|i| i.start_message_key.is_some()),
        "the snapshot must persist the instance's starting message key"
    );
    assert!(
        kicked_snap
            .state
            .message_subscriptions
            .values()
            .any(|s| s.instance_key == kicked_inst && s.start_message_key.is_some()),
        "the snapshot must persist the subscription's starting message key"
    );

    // #3429: a pause then resume leaves the phase `Exporting` but latches
    // `exporting_control_latched`, so the drift guard pins the sticky latch.
    for phase in [
        nanobpmn_engine_core::ExportingPhase::Paused,
        nanobpmn_engine_core::ExportingPhase::Exporting,
    ] {
        journal.extend(
            engine
                .apply_command_at(Command::SetExportingPhase { phase, revision: 0 }, T0)
                .expect("set exporting phase"),
        );
    }
    assert!(engine.exporting_control_required());

    // #3927 review: a routed canonical subscription carrying the subscribing
    // process id sets the sticky `subscription_process_id_latched`, so the
    // golden records the field as added and the determinism comparator
    // erases it against a v0.27.0 checkpoint that never wrote it. Its keys
    // are the subscribing instance partition's (1), as a routed open's are.
    journal.extend(
        engine
            .apply_command_at(
                Command::OpenMessageSubscription {
                    subscription_key: nanobpmn_engine_core::compose_key(1, 1),
                    instance_key: nanobpmn_engine_core::compose_key(1, 2),
                    element_instance_key: nanobpmn_engine_core::compose_key(1, 3),
                    element_id: "await".into(),
                    message_name: "payment-received".into(),
                    correlation_key: "order-3927".into(),
                    kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
                    delivery_key: 0,
                    start_message_key: None,
                    process_id: Some("order".into()),
                },
                T0,
            )
            .expect("open routed subscription"),
    );
    assert!(engine.subscription_process_id_required());

    let snapshot = engine.snapshot();
    (snapshot, journal)
}

/// Decodes a #2578 fan-out continuation witness from its wire form.
fn fanout_witness(json: &str) -> Event {
    serde_json::from_str(json).expect("fan-out continuation witness decodes")
}

/// Serialized-shape witnesses for event frames / fields the executed corpus
/// cannot yet produce (#1374): the modify / migrate behaviour that populates
/// them lands in later slices, but the persisted shape is pinned here, once,
/// with every new field non-default.
fn build_event_witnesses() -> Vec<Event> {
    let mut vars = BTreeMap::new();
    vars.insert("x".to_string(), Value::Int(1));
    let scoped = VariableInstruction {
        variables: vars.clone(),
        scope_id: Some("sub".to_string()),
    };
    let mut out = vec![
        // The #3026 user-task cancellation instant (#3047): the executed
        // corpus never cancels a user task, so `canceled_at` is pinned here
        // with a non-zero instant that a dropped/renamed field would lose.
        Event::UserTaskCanceled {
            user_task_key: 125,
            instance_key: 122,
            canceled_at: 1_700_000_000_042,
        },
        // The #4779 deferred completion of an ad-hoc container a running tool
        // keeps open, or (#4853) one that cancelled its remaining instances
        // and runs its `end` listeners. The executed corpus never defers one.
        Event::AdHocCompletionDeferred {
            instance_key: 126,
            container_key: 127,
            cancelled: true,
        },
        // The #1555 event sub-process held payload (a correlated payload
        // parked until the container's start event activates).
        Event::EventSubProcessPayloadHeld {
            instance_key: 30,
            scope_key: 31,
            variables: vars.clone(),
        },
        // The #1405 Raft applied-entry record: the last record of a committed
        // entry's atomic journal frame. The executed corpus never applies
        // through Raft, so the frame is pinned here.
        Event::RaftEntryApplied {
            index: 41,
            raft_state: "{\"opaque\":true}".to_string(),
            start_dispatch_rr: 7,
            at_ms: 1_700_000_000_000,
        },
        // The #2198 cross-partition subscription opening of a message-started
        // instance: carries the starting message key the routed subscription
        // must never correlate. The executed corpus is single-partition.
        Event::MessageSubscriptionOpening {
            subscription_key: 50,
            instance_key: 51,
            element_instance_key: 52,
            element_id: "await".into(),
            message_name: "kick".to_string(),
            correlation_key: "o-1".to_string(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
            delivery_key: 50,
            start_message_key: Some(53),
            process_id: Some("order-process".into()),
        },
        // The #1661 replicated lenient-completion flip (ADR 0066 slice 2).
        Event::LenientCompletionSet { lenient: true },
        // The #3276 replicated exporting-phase change (pause/resume exporting).
        Event::ExportingPhaseSet {
            phase: nanobpmn_engine_core::ExportingPhase::SoftPaused,
            revision: 7,
        },
        // The #2118 retained call-activity release output, journaled just
        // before an output-consuming child's completion.
        Event::CallReleaseOutputsRetained {
            instance_key: 60,
            call_element_instance_key: 61,
            child_instance_key: 62,
            variables: vars.clone(),
        },
        // The #2118 marker that a retained release began its bridge.
        Event::CallReleaseStarted {
            instance_key: 60,
            call_element_instance_key: 61,
        },
        // The #901 bottom-to-top scope-subscription completion frame.
        Event::CompensationScopeSubscriptionCompleted {
            instance_key: 1,
            throw_element_instance_key: 2,
            scope_subscription_key: 3,
        },
        // The #1300 message-start correlation record, and the cross-partition
        // dispatch carrying the triggering message.
        Event::MessageStartEventCorrelated {
            message_key: 20,
            subscription_key: 21,
            process_definition_key: 21,
            process_id: "p".to_string(),
            instance_key: 22,
            element_id: "start".to_string(),
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            lock_partition: None,
        },
        Event::StartInstanceDispatched {
            process_id: "p".to_string(),
            start_element_id: "start".to_string(),
            variables: BTreeMap::new(),
            tags: vec![],
            business_id: Some("b".to_string()),
            target_partition: 1,
            message_start: Some(MessageStartCorrelation {
                message_key: 20,
                process_definition_key: 21,
                message_name: "m".to_string(),
                correlation_key: "c".to_string(),
                lock_partition: None,
            }),
            delivery_key: 25,
            source_definition_key: 21,
            ack_protocol: true,
        },
        // The #2404 start-dispatch receipt frames (additive variants).
        Event::StartInstanceDispatchDelivered {
            delivery_key: 25,
            partition: 1,
        },
        Event::StartInstanceDispatchAcknowledged {
            delivery_key: 25,
            partition: 1,
            // #2501: additive low watermark.
            low_watermark: 30,
        },
        Event::StartInstanceDispatchSettled {
            delivery_key: 25,
            partition: 1,
            // #2501: additive low watermark.
            low_watermark: 30,
        },
        // The #2137 message-start lock frames (additive variants and an
        // additive `lock_partition` field, no version bump).
        Event::MessageStartEventCorrelated {
            message_key: 20,
            subscription_key: 21,
            process_definition_key: 21,
            process_id: "p".to_string(),
            instance_key: 22,
            element_id: "start".to_string(),
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            lock_partition: Some(1),
        },
        Event::MessageStartLockAcquired {
            partition: 1,
            process_id: "p".to_string(),
            correlation_key: "c".to_string(),
            message_key: 20,
        },
        Event::MessageStartDeferred {
            partition: 1,
            process_id: "p".to_string(),
            correlation_key: "c".to_string(),
            message_key: 26,
            message_name: "m".to_string(),
            start_element_id: "start".to_string(),
            process_definition_key: 21,
            variables: vars.clone(),
            business_id: Some("b".to_string()),
            deadline: 60_000,
        },
        Event::MessageStartDeferredRemoved {
            partition: 1,
            process_id: "p".to_string(),
            correlation_key: "c".to_string(),
            message_key: 26,
        },
        Event::MessageStartLockReleased {
            partition: 1,
            process_id: "p".to_string(),
            correlation_key: "c".to_string(),
            message_key: 20,
            instance_key: 22,
        },
        Event::MessageStartLockReleaseDispatched {
            lock_partition: 1,
            process_id: "p".to_string(),
            correlation_key: "c".to_string(),
            message_key: 20,
            instance_key: 22,
            delivery_key: 27,
        },
        // The #1874 message-buffer frames (additive variants, no version
        // bump): a buffered publish, its correlation to a later-opened
        // subscription, and its TTL expiry.
        Event::MessageBuffered {
            message_key: 20,
            partition: 1,
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            deadline: 60_000,
            message_id: Some("id-1".to_string()),
            variables: vars.clone(),
            correlated_instances: vec![22],
            // A pre-#1943-review record: the TTL field is absent.
            time_to_live: 0,
            business_id: None,
        },
        // #1943 review (additive field, no version bump): the requested TTL,
        // compared on a `message_id` retry.
        Event::MessageBuffered {
            message_key: 23,
            partition: 1,
            message_name: "m".to_string(),
            correlation_key: "c".to_string(),
            deadline: 70_000,
            message_id: Some("id-2".to_string()),
            variables: vars.clone(),
            correlated_instances: vec![],
            time_to_live: 10_000,
            // #1943 review (additive field, no version bump): the business
            // id, compared on a `message_id` retry.
            business_id: Some("biz-1".to_string()),
        },
        Event::BufferedMessageCorrelated {
            message_key: 20,
            partition: 1,
            subscription_key: 21,
            instance_key: 23,
        },
        Event::MessageExpired {
            message_key: 20,
            partition: 1,
        },
        // #1943: partition 0's at-most-once delivery record of a buffered
        // publication with a messageId (additive variant, no version bump).
        Event::MessageDeliveryRecorded {
            message_key: 20,
            partition: 0,
            deadline: 60_000,
            recorded_at: 1_000,
        },
        // The #1874 ack-paced buffered drain (additive variants + an
        // additive `ack_partition` on `RemoteMessageCorrelation`).
        Event::RemoteMessageCorrelation {
            subscription_key: 21,
            message_key: 20,
            instance_key: 23,
            element_instance_key: 24,
            element_id: "b".into(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::NonInterruptingBoundary {
                boundary_element_id: "nb".into(),
            },
            variables: vars.clone(),
            delivery_key: 26,
            ack_partition: Some(1),
        },
        Event::MessageCorrelationAcknowledging {
            subscription_key: 21,
            message_key: 20,
            instance_key: 23,
            accepted: true,
            consumed: true,
            deferred: false,
            partition: 0,
            target_partition: 1,
            delivery_key: 26,
            // #2037 resolved post-migration consumption metadata (additive).
            element_id: Some("b2".into()),
        },
        // #1949 resume handshake (additive variant).
        Event::MessageSubscriptionResuming {
            subscription_key: 21,
            instance_key: 23,
            correlation_key: "order-1".into(),
            generation: 2,
        },
        // #1949 resume confirmation (additive variants).
        Event::MessageSubscriptionResumed {
            subscription_key: 21,
            instance_key: 23,
            partition: 1,
            generation: 2,
        },
        Event::MessageSubscriptionResumeConfirmed {
            subscription_key: 21,
            instance_key: 23,
            generation: 2,
        },
        // #4717 interrupted ad-hoc container (additive variant).
        Event::AdHocInterrupted {
            instance_key: 23,
            container_key: 24,
        },
        // #1949 activation latch record (additive variant).
        // The #2700 caller attribution: a command's lead record. One
        // witness with every claim set, so each member's wire name is pinned.
        Event::CallerAttributed {
            command: "cancel_instance".to_string(),
            caller: nanobpmn_engine_core::CallerClaims {
                authorized_username: Some("oidc:corp:alice".to_string()),
                authorized_client_id: None,
                authorized_anonymous_user: false,
                authorized_tenants: vec!["t1".to_string()],
                user_token_claims: BTreeMap::from([(
                    "department".to_string(),
                    "\"ops\"".to_string(),
                )]),
                user_groups_claims: vec!["admins".to_string()],
                user_groups_claim_present: true,
            },
            records: 3,
        },
        Event::RemoteBufferedDeliveryActivated { partition: 1 },
        // #2004 event-gateway-runtime-v1 latch record (additive variant).
        Event::EventGatewayRuntimeActivated { partition: 1 },
        // #3464 boundary-canceling-listeners-v1 latch record (additive variant).
        Event::BoundaryCancelingListenersActivated { partition: 1 },
        Event::MessageCorrelationAckV2Activated { partition: 1 },
        // #2387 staged-deployment-install latch record (additive variant).
        Event::DeploymentInstallStagingActivated { partition: 0 },
        // #2423 marker-published staged install unit (additive variant and
        // additive `marked` field, every field non-default).
        Event::DeploymentInstallStaged {
            records: Vec::new(),
            unit: 3,
            seq: 1,
            marked: true,
        },
        Event::DeploymentInstallCommitted { unit: 3, seq: 2 },
        // #2420 leading fragment of a near-limit staged record (additive
        // variant).
        Event::DeploymentInstallFragmentStaged {
            unit: 3,
            seq: 1,
            bytes: "{\"ProcessDeployed\":".to_string(),
            identity: false,
            model_capabilities: Vec::new(),
            revision: false,
        },
        // #2701 a staged slice of an IdentityChanged record carries the
        // typed identity flag (additive field).
        Event::DeploymentInstallFragmentStaged {
            unit: 3,
            seq: 1,
            bytes: "{\"IdentityChanged\":".to_string(),
            identity: true,
            model_capabilities: Vec::new(),
            revision: false,
        },
        // #2803 a staged slice of a stamped identity record carries the
        // typed revision flag (additive field).
        Event::DeploymentInstallFragmentStaged {
            unit: 3,
            seq: 1,
            bytes: "{\"IdentityChanged\":".to_string(),
            identity: true,
            revision: true,
            model_capabilities: Vec::new(),
        },
        // #2404 start-dispatch-ack-v1 latch record (additive variant).
        Event::StartDispatchAckActivated { partition: 1 },
        // #4222 adhoc-container-outputs-v1 latch record (additive variant).
        Event::AdhocContainerOutputsActivated { partition: 1 },
        // #4237 generic capability activation latch record (additive variant).
        Event::CapabilitiesActivated {
            partition: 1,
            features: vec!["terminal-deadlines-v1".to_string()],
            activated_at: Some(120_000),
        },
        // #1949 receipt settlement (additive variants).
        Event::MessageCorrelationSettled {
            subscription_key: 21,
            delivery_key: 26,
            partition: 1,
        },
        Event::MessageCorrelationReceiptSettled {
            subscription_key: 21,
            delivery_key: 26,
        },
        Event::MessageCorrelationAcknowledged {
            subscription_key: 21,
            message_key: 20,
            accepted: false,
            consumed: false,
            deferred: false,
            partition: 1,
            element_id: Some("b2".into()),
        },
        // The #1497 routed-delivery ledger frame (additive variant, no version
        // bump): the recipient partition's dedup / close-tombstone record.
        Event::RoutedDeliveryRecorded {
            delivery_key: 25,
            recipient_partition: 2,
            subscription_key: Some(6),
            close_tombstone: true,
            awaiting_ack: false,
        },
        // The #2404 pinned start-dispatch entry (additive field).
        Event::RoutedDeliveryRecorded {
            delivery_key: 25,
            recipient_partition: 1,
            subscription_key: None,
            close_tombstone: false,
            awaiting_ack: true,
        },
        // #2578 chunked fan-out continuation frames: the executed corpus
        // never exceeds the fan-out cap, so both kinds are pinned here. The
        // continuation payload type is not re-exported, so the witnesses are
        // decoded from their wire form (which the golden then pins).
        fanout_witness(
            r#"{"FanoutContinuationRecorded":{"partition":0,"key":40,"continuation":{"SignalBroadcast":{"signal_key":40,"signal_name":"go","variables":{},"watermark":48,"cursor":44,"operation_reference":7}}}}"#,
        ),
        fanout_witness(
            r#"{"FanoutContinuationRecorded":{"partition":0,"key":41,"continuation":{"CancelInstance":{"instance_key":41,"operation_reference":null}}}}"#,
        ),
        // #3559 same-instance scope-teardown continuation (additive variant).
        fanout_witness(
            r#"{"FanoutContinuationRecorded":{"partition":0,"key":42,"continuation":{"ScopeTeardown":{"instance_key":41,"scope_element_instance_key":43,"subscription_key":42,"signal_key":44,"operation_reference":null}}}}"#,
        ),
        // #3559 review: the announced containers (additive, serde default).
        fanout_witness(
            r#"{"FanoutContinuationRecorded":{"partition":0,"key":42,"continuation":{"ScopeTeardown":{"instance_key":41,"scope_element_instance_key":43,"subscription_key":42,"signal_key":44,"operation_reference":null,"announced":[43,45]}}}}"#,
        ),
        Event::FanoutContinuationCleared {
            partition: 0,
            key: 40,
        },
        // #3611: a staged signal recipient output (additive variants),
        // written only when one recipient's output alone exceeds the budget.
        Event::SignalOutputStaged {
            instance_key: 41,
            subscription_key: 46,
            signal_key: 40,
            seq: 0,
            now_ms: 1_700_000_000_000,
            rng_state: 7,
            // Every token variant, so the stream's encoding is pinned too.
            tokens: vec![
                StagedToken::Record {
                    instance_key: 41,
                    scope_key: Some(42),
                },
                StagedToken::Str("res".to_owned()),
                StagedToken::StrMore("ult".to_owned()),
                StagedToken::MapStart,
                StagedToken::Str("copy0".to_owned()),
                StagedToken::ListStart,
                StagedToken::Scalar(Value::Int(1)),
                StagedToken::End,
                StagedToken::End,
            ],
        },
        Event::SignalOutputCommitted {
            instance_key: 41,
            subscription_key: 46,
            signal_key: 40,
        },
        Event::SignalOutputStagingCleared {
            instance_key: 41,
            subscription_key: 46,
            signal_key: 40,
        },
        // #3558: the forced-teardown replay fence, written only by a chunked
        // forced teardown the executed corpus never exceeds the cap for.
        // #4663: the executed corpus never updates a job's priority.
        Event::JobPriorityUpdated {
            job_key: 47,
            instance_key: 41,
            priority: -7,
            operation_reference: Some(9),
        },
        Event::FanoutTeardownForced {
            partition: 0,
            key: 41,
        },
        // #3698: the staged scope-teardown replay fence, written once per
        // partition by the first teardown recorded under the staged semantics.
        Event::ScopeTeardownStaged {
            partition: 0,
            key: 41,
        },
        // #3597: the enforcement-policy downgrade fence, written once per
        // partition by the Raft leader's fence command or inline on a single
        // node; the executed corpus never enables the policy.
        Event::EnforcementPolicyFenced { partition: 0 },
        // The #1402 carried-selection frame: a split gateway journals the
        // outgoing-flow indices it picked while ACTIVATING so completion takes
        // exactly those flows. The executed corpus completes its gateways in
        // the same command that selects them, so the frame is pinned here.
        Event::GatewayRouteSelected {
            instance_key: 1,
            element_instance_key: 2,
            element_id: "g".to_string(),
            flows: vec![0, 2],
        },
        // #2003 gateway-owned subscription frames (not yet emitted by execution,
        // so pinned here).
        // A legacy (#1676) journal record: a catch armed by a completed
        // gateway. Never emitted since #2004, but old journals carry it and
        // must still decode (and are then refused as a legacy race).
        Event::ElementActivating {
            instance_key: 1,
            element_instance_key: 3,
            element_id: "m1".to_string(),
            scope: 0,
            race: Some(2),
            started_at: 0,
        },
        Event::EventGatewaySubscriptionsOpened {
            instance_key: 1,
            gateway_element_instance_key: 2,
            gateway_element_id: "g".to_string(),
            catch_element_ids: vec!["m1".to_string(), "t1".to_string()],
        },
        Event::EventGatewayTriggered {
            instance_key: 1,
            gateway_element_instance_key: 2,
            catch_element_id: "m1".to_string(),
            catch_element_instance_key: 3,
            variables: BTreeMap::from([("payload".to_string(), Value::Int(21))]),
        },
        Event::EventGatewayTriggerDiscarded {
            instance_key: 1,
            catch_element_instance_key: 3,
        },
        Event::ProcessInstanceModified {
            instance_key: 1,
            activate_instructions: vec![ActivateElementInstruction {
                element_id: "task".to_string(),
                variables: vars,
                ancestor_element_instance_key: Some(2),
                variable_instructions: vec![scoped.clone()],
            }],
            terminate_instructions: vec![3],
            terminate_element_ids: vec!["old".to_string()],
            move_instructions: vec![
                MoveInstruction {
                    source: MoveSource::ById("a".to_string()),
                    target_element_id: "b".to_string(),
                    ancestor_scope: AncestorScopeInstruction::Direct(2),
                    variable_instructions: vec![scoped],
                },
                MoveInstruction {
                    source: MoveSource::ByKey(4),
                    target_element_id: "b".to_string(),
                    ancestor_scope: AncestorScopeInstruction::Inferred,
                    variable_instructions: vec![],
                },
                MoveInstruction {
                    source: MoveSource::ById("c".to_string()),
                    target_element_id: "b".to_string(),
                    ancestor_scope: AncestorScopeInstruction::SourceParent,
                    variable_instructions: vec![],
                },
            ],
            activated_element_instance_keys: vec![5, 6],
        },
        Event::ProcessInstanceMigrated {
            instance_key: 1,
            target_process_id: "p2".to_string(),
            target_process_definition_key: 7,
            element_mappings: vec![("sub".to_string(), "sub2".to_string())],
            migrated_flow_scopes: vec![MigratedElementInstance {
                element_instance_key: 8,
                source_element_id: "sub".to_string(),
                target_element_id: "sub2".to_string(),
            }],
            subscriptions: vec![
                MigratedSubscription {
                    element_instance_key: 9,
                    element_id: "msg".to_string(),
                    action: SubscriptionMigrationAction::Retained,
                    trigger: MigratedSubscriptionTrigger::Message {
                        subscription_key: 10,
                        message_name: "m".to_string(),
                        correlation_key: "c".to_string(),
                    },
                },
                MigratedSubscription {
                    element_instance_key: 11,
                    element_id: "timer".to_string(),
                    action: SubscriptionMigrationAction::Recreated,
                    trigger: MigratedSubscriptionTrigger::Timer {
                        timer_key: 12,
                        due_at: 13,
                    },
                },
                MigratedSubscription {
                    element_instance_key: 14,
                    element_id: "sig".to_string(),
                    action: SubscriptionMigrationAction::Created,
                    trigger: MigratedSubscriptionTrigger::Signal {
                        subscription_key: 15,
                        signal_name: "s".to_string(),
                    },
                },
                MigratedSubscription {
                    element_instance_key: 16,
                    element_id: "gone".to_string(),
                    action: SubscriptionMigrationAction::Deleted,
                    trigger: MigratedSubscriptionTrigger::Message {
                        subscription_key: 17,
                        message_name: "m2".to_string(),
                        correlation_key: String::new(),
                    },
                },
            ],
            child_instances: vec![MigratedChildInstance {
                call_activity_element_instance_key: 18,
                child_instance_key: 19,
                target_element_id: "call2".to_string(),
            }],
            join_scoped: true,
            compensation_subscriptions: vec![MigratedCompensationSubscription {
                source_element_id: "a".to_string(),
                source_element_instance_key: 20,
                source_handler: "undoA".to_string(),
                source_boundary_id: "bA".to_string(),
                target_element_id: "c".to_string(),
                target_handler: "undoC".to_string(),
                target_boundary_id: "bC".to_string(),
                multi_instance_body: Some(false),
            }],
            compensation_migrated: true,
        },
        // The #1181 settlement-ledger frame (additive variant, no version bump).
        Event::JobSettlementRecorded {
            job_key: 23,
            instance_key: 24,
            outcome: nanobpmn_engine_core::JobSettlementOutcome::Failed,
            lease_token: "nano-lease:0000000000000019".to_string(),
        },
        // The #1447 off-heap-orphan quarantine tombstone frame (additive
        // variant, no version bump): pins its field names so a rename fails
        // the drift guard instead of breaking replay of old journals. The
        // #1587 `episode` field is additive (`serde(default)`), pinned here
        // non-default.
        Event::VariablesLostQuarantined {
            instance_key: 25,
            incident_key: 26,
            episode: 26,
        },
        // The #1587-review orphan-stamp supersede signal (additive variant, no
        // version bump): emitted when a stamped quarantine's episode no longer
        // matches the allocator's position, so the report is re-stamped and
        // re-proposed rather than silently dropped. The #1608 `kind` field is
        // additive (`serde(default)`), pinned here non-default.
        Event::OrphanStampSuperseded {
            instance_key: 27,
            episode: 26,
            kind: Some(nanobpmn_engine_core::OrphanKind::Resident),
        },
        // #1657 cluster-variable lifecycle (additive variants, no version
        // bump): replicated configuration state, every field non-default.
        Event::ClusterVariableCreated {
            tenant_id: None,
            name: "region".to_string(),
            value: Value::Str("EMEA".to_string()),
            kind: nanobpmn_engine_core::ClusterVariableKind::Json,
            metadata: std::collections::BTreeMap::from([("k".to_string(), Value::Int(1))]),
            revision: 4,
            distributed: true,
        },
        Event::ClusterVariableUpdated {
            tenant_id: Some("t1".to_string()),
            name: "region".to_string(),
            value: Value::Str("APAC".to_string()),
            metadata: std::collections::BTreeMap::from([("k".to_string(), Value::Int(2))]),
            kind: nanobpmn_engine_core::ClusterVariableKind::SecretReference,
            revision: 5,
            distributed: true,
        },
        Event::ClusterVariableDeleted {
            tenant_id: Some("t1".to_string()),
            name: "region".to_string(),
            revision: 6,
            distributed: true,
        },
        // #3277 global user-task listener lifecycle (additive variants, no
        // version bump), every field non-default.
        Event::GlobalTaskListenerCreated {
            listener: nanobpmn_engine_core::GlobalTaskListener {
                id: "audit".to_string(),
                job_type: "audit-job".to_string(),
                event_types: vec![
                    nanobpmn_engine_core::GlobalTaskListenerEventType::Creating,
                    nanobpmn_engine_core::GlobalTaskListenerEventType::Completing,
                ],
                retries: 5,
                after_non_global: true,
                priority: 7,
                source: nanobpmn_engine_core::GlobalListenerSource::Configuration,
            },
            revision: 7,
            distributed: true,
        },
        Event::GlobalTaskListenerUpdated {
            listener: nanobpmn_engine_core::GlobalTaskListener {
                id: "audit".to_string(),
                job_type: "audit-job-2".to_string(),
                event_types: vec![nanobpmn_engine_core::GlobalTaskListenerEventType::All],
                retries: 1,
                after_non_global: true,
                priority: -3,
                source: nanobpmn_engine_core::GlobalListenerSource::Api,
            },
            revision: 8,
            distributed: true,
        },
        Event::GlobalTaskListenerDeleted {
            id: "audit".to_string(),
            revision: 9,
            distributed: true,
        },
        // #3606 distribution acknowledgements (additive variant, no version
        // bump): partition 0 clears a pending distribution.
        Event::DistributionAcknowledged {
            target: nanobpmn_engine_core::DistributionTarget::ClusterVariable {
                tenant_id: Some("t1".to_string()),
                name: "region".to_string(),
            },
            revision: 6,
        },
        Event::DistributionAcknowledged {
            target: nanobpmn_engine_core::DistributionTarget::GlobalTaskListener {
                id: "audit".to_string(),
            },
            revision: 9,
        },
        // #3606 recipient journal fence (additive variant, no version bump).
        Event::ConfigDistributionActivated { partition: 2 },
        // #2447 resource-deletion release outbox (additive variants, no
        // version bump): only a multi-partition engine emits them, so the
        // single-partition executed corpus never does. Pinned here with
        // every field non-default (`tombstone: true`) so a rename fails the
        // drift guard instead of breaking replay of old journals.
        Event::ResourceDeletionReleaseQueued {
            partition: 1,
            resource_key: 28,
            target: 2,
            through: 29,
            tombstone: true,
            drain: false,
        },
        // #3209: the drain-stamped owed copy (`drain` non-default).
        Event::ResourceDeletionReleaseQueued {
            partition: 1,
            resource_key: 28,
            target: 2,
            through: 29,
            tombstone: true,
            drain: true,
        },
        Event::ResourceDeletionReleaseAcked {
            partition: 1,
            resource_key: 28,
            target: 2,
            through: 29,
            tombstone: true,
        },
        // #3209: a deletion draining on a partition with live instances.
        Event::ResourceDeletionDraining {
            partition: 1,
            resource_key: 28,
            kind: nanobpmn_engine_core::DeletedResourceKind::Process,
            delete_history: true,
        },
        // #3273: a deferred `deleteHistory` cleanup and its completion.
        Event::HistoryCleanupDeferral {
            partition: 0,
            resource_key: 28,
            pending: true,
            operation_reference: Some(77),
        },
        Event::HistoryCleanupDeferral {
            partition: 0,
            resource_key: 28,
            pending: false,
            operation_reference: None,
        },
    ];
    out.extend(identity_witnesses());
    out
}

/// #2701 identity-record witnesses: every `IdentityRecord` variant (all fields
/// non-default, every `ResourceMatcher` variant) wrapped in
/// `Event::IdentityChanged`, plus a `Synced` carrying the populated
/// `IdentityState` folded from them — the same type the engine snapshot's
/// `identity` field persists. The shape-token golden skips payloads it reads
/// as variable maps, so these byte-pinned witnesses are what make a rename of
/// an identity variant or field fail the drift guard.
fn identity_witnesses() -> Vec<Event> {
    use nanobpmn_engine_core::identity::{
        Authorization, AuthorizationResourceType, EntityType, IdentityRecord, IdentityState,
        MappingRule, Membership, MembershipTarget, NamedEntity, OwnerType, PermissionType,
        ResourceMatcher, User,
    };
    let user = User {
        key: 40,
        username: "demo".to_string(),
        name: "Demo".to_string(),
        email: "demo@example.com".to_string(),
        password_hash: "$argon2id$v=19$m=19456,t=2,p=1$c2FsdHNhbHQ$aGFzaGhhc2hoYXNoaGFzaA"
            .to_string(),
    };
    let named = |key, id: &str| NamedEntity {
        key,
        id: id.to_string(),
        name: format!("{id} name"),
        description: format!("{id} description"),
    };
    let rule = MappingRule {
        key: 44,
        mapping_rule_id: "rule".to_string(),
        name: "Rule".to_string(),
        claim_name: "sub".to_string(),
        claim_value: "demo".to_string(),
    };
    let auth = |key, resource| Authorization {
        key,
        owner_type: OwnerType::Role,
        owner_id: "worker".to_string(),
        resource_type: AuthorizationResourceType::UserTask,
        resource,
        permissions: [PermissionType::Read, PermissionType::Claim]
            .into_iter()
            .collect(),
    };
    let member = Membership {
        target: MembershipTarget::Group,
        target_id: "team".to_string(),
        entity_type: EntityType::User,
        entity_id: "demo".to_string(),
    };
    let records = vec![
        IdentityRecord::UserCreated(user.clone()),
        IdentityRecord::UserUpdated(user.clone()),
        IdentityRecord::UserDeleted(user.clone()),
        IdentityRecord::GroupCreated(named(41, "team")),
        IdentityRecord::GroupUpdated(named(41, "team")),
        IdentityRecord::GroupDeleted(named(41, "team")),
        IdentityRecord::RoleCreated(named(42, "worker")),
        IdentityRecord::RoleUpdated(named(42, "worker")),
        IdentityRecord::RoleDeleted(named(42, "worker")),
        IdentityRecord::TenantCreated(named(43, "acme")),
        IdentityRecord::TenantUpdated(named(43, "acme")),
        IdentityRecord::TenantDeleted(named(43, "acme")),
        IdentityRecord::MappingRuleCreated(rule.clone()),
        IdentityRecord::MappingRuleUpdated(rule.clone()),
        IdentityRecord::MappingRuleDeleted(rule.clone()),
        IdentityRecord::AuthorizationCreated(auth(45, ResourceMatcher::Any)),
        IdentityRecord::AuthorizationUpdated(auth(45, ResourceMatcher::Id("task".to_string()))),
        IdentityRecord::AuthorizationDeleted(auth(
            45,
            ResourceMatcher::Property("assignee".to_string()),
        )),
        IdentityRecord::MemberAdded(member.clone()),
        IdentityRecord::MemberRemoved(member.clone()),
        IdentityRecord::Initialized,
    ];
    // A populated state: one live entity of every kind (the `*Created`
    // records), every membership, and `initialized`.
    let mut state = IdentityState::default();
    for r in [
        IdentityRecord::UserCreated(user),
        IdentityRecord::GroupCreated(named(41, "team")),
        IdentityRecord::RoleCreated(named(42, "worker")),
        IdentityRecord::TenantCreated(named(43, "acme")),
        IdentityRecord::MappingRuleCreated(rule),
        IdentityRecord::AuthorizationCreated(auth(
            45,
            ResourceMatcher::Property("assignee".to_string()),
        )),
        IdentityRecord::MemberAdded(member),
        IdentityRecord::Initialized,
    ] {
        state.apply(&r, 0);
    }
    assert!(
        !state.is_unused(),
        "the Synced witness must carry a populated state"
    );
    let mut out: Vec<Event> = records
        .into_iter()
        .map(|record| Event::IdentityChanged {
            record,
            revision: 0,
        })
        .collect();
    out.push(Event::IdentityChanged {
        record: IdentityRecord::Synced(Box::new(state.clone())),
        revision: 0,
    });
    // #2803: a delta stamped with partition 0's revision, and a sync
    // carrying the revision of the state it captured.
    out.push(Event::IdentityChanged {
        record: IdentityRecord::Initialized,
        revision: 7,
    });
    let mut revised = state;
    revised.revision = 7;
    // Pin the persisted tombstone map and full-sync baseline too, so a
    // rename/removal of either field fails the drift guard.
    revised
        .entity_revisions
        .insert("user:witness-deleted".to_string(), 5);
    revised.sync_baseline = 6;
    out.push(Event::IdentityChanged {
        record: IdentityRecord::Synced(Box::new(revised)),
        revision: 0,
    });
    // #2827: the replicated enforcement policy record.
    out.push(Event::IdentityChanged {
        record: IdentityRecord::EnforcementPolicySet(
            nanobpmn_engine_core::identity::authz::AuthorizationPolicy {
                authorizations_enabled: true,
                multi_tenancy_checks_enabled: false,
            },
        ),
        revision: 0,
    });
    out
}

/// Pins the #1374 modify / migrate frame shapes (see [`build_event_witnesses`])
/// and proves they round-trip through the canonical journal decoder.
#[test]
fn event_witnesses_shape_is_pinned_to_version() {
    let witnesses = build_event_witnesses();
    assert_or_update_golden(&event_witnesses_golden_name(), &canonical_json(&witnesses));
    for event in &witnesses {
        let json = serde_json::to_string(event).expect("serialize witness");
        let decoded = nanobpmn_engine_core::decode_event_json(&json).expect("decode witness");
        assert_eq!(&decoded, event);
    }
}

/// Pins the **command and emitted-event shape vocabularies** of the
/// determinism corpus (#1698): every variant tag and variant-qualified field
/// its commands use (`examples/determinism/`, which covers every `Command`
/// variant) and every one the events they emit carry. The previous-release
/// determinism gate derives its additive set as
/// `vocabulary(golden @ HEAD) − vocabulary(golden @ prev tag)` over this
/// directory and fails on any previous-release decode failure, new event
/// variant or new field that set does not record — so every shape the gate
/// compares is pinned here, and a new one lands only as a reviewed
/// (`UPDATE_GOLDEN=1`) additive decision.
#[test]
fn determinism_corpus_shapes_are_pinned_to_version() {
    let corpus = determinism_corpus::build(0);
    let commands: Vec<serde_json::Value> = corpus
        .iter()
        .map(|(_, c)| serde_json::to_value(c).expect("serialize command"))
        .collect();
    // Replay pre-latch (#2004), exactly as the corpus is generated and as the
    // determinism runner replays it: a latched engine takes the gateway-owned
    // trigger path, mints different keys, and every later corpus command
    // then addresses the wrong entity.
    let mut engine = Engine::new();
    engine.set_event_gateway_runtime(false);
    let mut events = Vec::new();
    for (now, command) in corpus {
        if let Ok(emitted) = engine.apply_command_at(command, now) {
            events.extend(
                emitted
                    .iter()
                    .map(|e| serde_json::to_value(e).expect("event")),
            );
        }
    }
    assert_or_update_golden(
        &command_shapes_golden_name(),
        &canonical_json(&determinism_compare::shape_list(&commands)),
    );
    assert_or_update_golden(
        &event_shapes_golden_name(),
        &canonical_json(&determinism_compare::shape_list(&events)),
    );
}

/// #2423: a pre-#2423 `DeploymentInstallStaged` (no `marked`) decodes as a
/// legacy (unmarked) unit, and an unmarked record still serializes without
/// the field, byte-identical to its pre-#2423 encoding.
#[test]
fn pre_2423_deployment_install_staged_decodes_as_legacy() {
    let old = r#"{"DeploymentInstallStaged":{"records":[],"unit":4,"seq":1}}"#;
    let decoded = nanobpmn_engine_core::decode_event_json(old).expect("decode old record");
    assert_eq!(
        decoded,
        Event::DeploymentInstallStaged {
            records: Vec::new(),
            unit: 4,
            seq: 1,
            marked: false,
        }
    );
    assert_eq!(serde_json::to_string(&decoded).expect("serialize"), old);
}

/// The #1300 additive `message_start` field defaults when absent: a pre-#1300
/// `StartInstanceDispatched` record still decodes (no format bump).
#[test]
fn pre_1300_start_instance_dispatched_decodes_with_defaults() {
    let old = r#"{"StartInstanceDispatched":{"process_id":"p","start_element_id":"s","variables":{},"target_partition":1}}"#;
    let decoded = nanobpmn_engine_core::decode_event_json(old).expect("decode old record");
    assert!(matches!(
        decoded,
        Event::StartInstanceDispatched {
            message_start: None,
            ..
        }
    ));
}

/// The #1657 additive `kind` field on `ClusterVariableUpdated` defaults to
/// `Json` when absent: a record journaled before the field existed still
/// decodes (no format bump). The field exists so a gateway derives the
/// update response from the proposal's own events instead of re-reading live
/// state (PR #1670 review); the state fold ignores it (an update preserves
/// the stored kind), so the default is replay-inert.
#[test]
fn pre_kind_cluster_variable_updated_decodes_with_default() {
    let old = r#"{"ClusterVariableUpdated":{"tenant_id":null,"name":"region","value":{"Str":"APAC"},"metadata":{}}}"#;
    let decoded = nanobpmn_engine_core::decode_event_json(old).expect("decode old record");
    assert!(matches!(
        decoded,
        Event::ClusterVariableUpdated {
            kind: nanobpmn_engine_core::ClusterVariableKind::Json,
            ..
        }
    ));
}

/// The #1497 additive `delivery_key` fields default to `0` ("no identity") when
/// absent: pre-#1497 records of all four routed source events still decode (no
/// format bump), and the recipient treats `0` as the legacy no-dedup path.
#[test]
fn pre_1497_routed_events_decode_with_zero_delivery_key() {
    let cases = [
        (
            r#"{"StartInstanceDispatched":{"process_id":"p","start_element_id":"s","variables":{},"target_partition":1}}"#,
            "StartInstanceDispatched",
        ),
        (
            r#"{"MessageSubscriptionOpening":{"subscription_key":1,"instance_key":2,"element_instance_key":3,"element_id":"e","message_name":"m","correlation_key":"c","kind":"IntermediateCatch"}}"#,
            "MessageSubscriptionOpening",
        ),
        (
            r#"{"MessageSubscriptionClosing":{"subscription_key":1,"instance_key":2,"element_instance_key":3,"element_id":"e","message_name":"m","correlation_key":"c"}}"#,
            "MessageSubscriptionClosing",
        ),
        (
            r#"{"RemoteMessageCorrelation":{"subscription_key":1,"message_key":2,"instance_key":3,"element_instance_key":4,"element_id":"e","kind":"IntermediateCatch","variables":{}}}"#,
            "RemoteMessageCorrelation",
        ),
    ];
    for (json, name) in cases {
        let decoded = nanobpmn_engine_core::decode_event_json(json)
            .unwrap_or_else(|e| panic!("decode old {name}: {e}"));
        let delivery_key = match decoded {
            Event::StartInstanceDispatched { delivery_key, .. }
            | Event::MessageSubscriptionOpening { delivery_key, .. }
            | Event::MessageSubscriptionClosing { delivery_key, .. }
            | Event::RemoteMessageCorrelation { delivery_key, .. } => delivery_key,
            other => panic!("{name} decoded to {other:?}"),
        };
        assert_eq!(delivery_key, 0, "{name} defaults delivery_key to 0");
    }
}

/// The #1874 additive `ack_partition` defaults to `None` (no ack pacing) when
/// absent: a pre-#1874 `RemoteMessageCorrelation` still decodes unchanged.
#[test]
fn pre_1874_remote_correlation_decodes_without_ack_pacing() {
    let json = r#"{"RemoteMessageCorrelation":{"subscription_key":1,"message_key":2,"instance_key":3,"element_instance_key":4,"element_id":"e","kind":"IntermediateCatch","variables":{},"delivery_key":5}}"#;
    match nanobpmn_engine_core::decode_event_json(json).expect("decode pre-#1874 record") {
        Event::RemoteMessageCorrelation { ack_partition, .. } => assert_eq!(ack_partition, None),
        other => panic!("decoded to {other:?}"),
    }
}

/// The #1405 additive `start_dispatch_rr` cursor defaults when absent: a
/// `RaftEntryApplied` record journaled before the field existed still decodes
/// (no format bump), resuming the rotation from zero as before.
#[test]
fn raft_entry_applied_without_cursor_decodes_with_default() {
    let old = r#"{"RaftEntryApplied":{"index":9,"raft_state":"{}"}}"#;
    let decoded = nanobpmn_engine_core::decode_event_json(old).expect("decode old record");
    assert_eq!(
        decoded,
        Event::RaftEntryApplied {
            index: 9,
            raft_state: "{}".to_string(),
            start_dispatch_rr: 0,
            at_ms: 0,
        }
    );
}

/// The #3026 additive terminal instants default when absent (#3047): a
/// pre-#3026 `UserTaskCompleted` / `UserTaskCanceled` record (written by a
/// previous release, no `completed_at` / `canceled_at`) still decodes, with
/// `0` (unknown), and a current record round-trips its instant.
#[test]
fn pre_3026_user_task_terminal_records_decode_with_zero_instant() {
    let old_canceled = r#"{"UserTaskCanceled":{"user_task_key":5,"instance_key":4}}"#;
    assert_eq!(
        nanobpmn_engine_core::decode_event_json(old_canceled).expect("decode old cancel"),
        Event::UserTaskCanceled {
            user_task_key: 5,
            instance_key: 4,
            canceled_at: 0
        }
    );
    let old_completed = r#"{"UserTaskCompleted":{"user_task_key":5,"instance_key":4}}"#;
    assert_eq!(
        nanobpmn_engine_core::decode_event_json(old_completed).expect("decode old completion"),
        Event::UserTaskCompleted {
            user_task_key: 5,
            instance_key: 4,
            completed_at: 0
        }
    );
    let current = Event::UserTaskCanceled {
        user_task_key: 5,
        instance_key: 4,
        canceled_at: 9,
    };
    let json = serde_json::to_string(&current).expect("encode");
    assert!(
        json.contains("\"canceled_at\":9"),
        "canceled_at not serialized: {json}"
    );
    assert_eq!(
        nanobpmn_engine_core::decode_event_json(&json).expect("decode"),
        current
    );
}

/// The #1374 additive fields default when absent: a pre-#1374
/// `ProcessInstanceMigrated` record (no flow-scope / subscription / child
/// fields) still decodes — the property that lets this change skip a
/// `SNAPSHOT_FORMAT_VERSION` bump.
#[test]
fn pre_1374_migrated_record_decodes_with_defaults() {
    let old = r#"{"ProcessInstanceMigrated":{"instance_key":1,"target_process_id":"p2","target_process_definition_key":7,"element_mappings":[["a","b"]]}}"#;
    let decoded = nanobpmn_engine_core::decode_event_json(old).expect("decode old record");
    assert_eq!(
        decoded,
        Event::ProcessInstanceMigrated {
            instance_key: 1,
            target_process_id: "p2".to_string(),
            target_process_definition_key: 7,
            element_mappings: vec![("a".to_string(), "b".to_string())],
            migrated_flow_scopes: vec![],
            subscriptions: vec![],
            child_instances: vec![],
            join_scoped: false,
            compensation_subscriptions: vec![],
            compensation_migrated: false,
        }
    );
}

/// The #897 additive fields default when absent: pre-#897 `CompensationTriggered`
/// / `CompensationHandlerCompleted` records (no handler-instance keys) still
/// decode — the property that lets this change skip a `SNAPSHOT_FORMAT_VERSION`
/// bump — and the decoded wait binding is empty, so replay falls back to the
/// historical element-id matching for that journal.
#[test]
fn pre_897_compensation_records_decode_with_defaults() {
    let old_trigger = r#"{"CompensationTriggered":{"instance_key":1,"throw_element_instance_key":2,"throw_element_id":"throw","scope":0,"handlers":["cancel"],"consumed":[3]}}"#;
    let decoded = nanobpmn_engine_core::decode_event_json(old_trigger).expect("decode old trigger");
    assert_eq!(
        decoded,
        Event::CompensationTriggered {
            instance_key: 1,
            throw_element_instance_key: 2,
            throw_element_id: "throw".to_string(),
            scope: 0,
            handlers: vec!["cancel".to_string()],
            consumed: vec![3],
            handler_instance_keys: vec![],
            scope_subscriptions: vec![],
            handler_scopes: vec![],
            scope_subscription_parents: vec![],
        }
    );
    let old_completed = r#"{"CompensationHandlerCompleted":{"instance_key":1,"throw_element_instance_key":2,"handler_element_id":"cancel"}}"#;
    let decoded =
        nanobpmn_engine_core::decode_event_json(old_completed).expect("decode old completion");
    assert_eq!(
        decoded,
        Event::CompensationHandlerCompleted {
            instance_key: 1,
            throw_element_instance_key: 2,
            handler_element_id: "cancel".to_string(),
            handler_element_instance_key: None,
        }
    );
}

/// Guards the `EngineSnapshot` / `State` serialized shape against silent drift.
#[test]
fn engine_snapshot_shape_is_pinned_to_version() {
    let (snapshot, _journal) = build_golden_corpus();
    let actual = canonical_json(&snapshot);
    if std::env::var_os("UPDATE_GOLDEN").is_none() {
        let expected =
            std::fs::read_to_string(golden_path(&snapshot_golden_name())).unwrap_or_default();
        if expected != actual {
            std::fs::write("/tmp/snap_actual.json", &actual).unwrap();
            std::fs::write("/tmp/snap_expected.json", &expected).unwrap();
        }
    }
    assert_or_update_golden(&snapshot_golden_name(), &actual);
}

/// Guards the `Event` serialized frame against silent drift, and lands the
/// replay corpus #1070/#1071 consume.
#[test]
fn event_corpus_shape_is_pinned_to_version() {
    let (_snapshot, journal) = build_golden_corpus();
    let actual = canonical_json(&journal);
    assert_or_update_golden(&event_corpus_golden_name(), &actual);
}

/// The corpus must round-trip: the checked-in golden snapshot deserializes back
/// into an `EngineSnapshot` a current build can load (so #1070/#1071, and any
/// real restart, can consume it). This also catches a golden that was
/// hand-edited into something the current types can no longer parse.
#[test]
fn golden_snapshot_deserializes_under_current_build() {
    // Skip the round-trip when regenerating (the file may not exist yet).
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        return;
    }
    let raw = std::fs::read_to_string(golden_path(&snapshot_golden_name()))
        .expect("read golden snapshot");
    let decoded: EngineSnapshot =
        serde_json::from_str(&raw).expect("golden snapshot deserializes under current build");
    // Rebuilding an engine from it must not panic (validates invariants like the
    // partition-id bound in `from_snapshot`).
    let _engine = Engine::from_snapshot(decoded);

    let raw_events = std::fs::read_to_string(golden_path(&event_corpus_golden_name()))
        .expect("read golden event corpus");
    let _decoded_events: Vec<Event> =
        serde_json::from_str(&raw_events).expect("golden event corpus deserializes");
}

/// Serialization is deterministic within a single build — a cheap self-check
/// that `canonical_json` really is stable (the read-model precedent has the
/// analogous `schema_fingerprint_is_stable_within_a_build`).
#[test]
fn golden_serialization_is_deterministic() {
    let (snapshot, journal) = build_golden_corpus();
    assert_eq!(canonical_json(&snapshot), canonical_json(&snapshot));
    assert_eq!(canonical_json(&journal), canonical_json(&journal));

    // And a fresh, independently-built corpus serializes identically — catches
    // any accidental dependence on per-process HashMap/HashSet iteration order.
    let (snapshot2, journal2) = build_golden_corpus();
    assert_eq!(canonical_json(&snapshot), canonical_json(&snapshot2));
    assert_eq!(canonical_json(&journal), canonical_json(&journal2));
}

/// Directly exercises the property the whole corpus relies on: `canonical_json`
/// must be **insensitive to HashMap insertion/iteration order**, emitting object
/// keys in sorted order. The `_is_deterministic` test above rebuilds the *same*
/// corpus, so within one process its HashMaps share a RandomState seed and can
/// end up in identical iteration order regardless of insertion — meaning it would
/// still pass even if `canonical_json` stopped sorting keys. This test defeats
/// that by inserting the *same* entries in two different orders and asserting the
/// canonical bytes match AND are sorted, so it fails the moment canonicalization
/// regresses (e.g. stops routing through serde_json's key-sorted `Value`).
#[test]
fn canonical_json_is_insensitive_to_map_insertion_order() {
    let entries = [
        ("zeta", Value::Int(1)),
        ("alpha", Value::Int(2)),
        ("mu", Value::Str("m".to_string())),
        ("beta", Value::Bool(true)),
    ];

    let mut forward: BTreeMap<String, Value> = BTreeMap::new();
    for (k, v) in entries.iter() {
        forward.insert((*k).to_string(), v.clone());
    }
    let mut reverse: BTreeMap<String, Value> = BTreeMap::new();
    for (k, v) in entries.iter().rev() {
        reverse.insert((*k).to_string(), v.clone());
    }

    let forward_json = canonical_json(&forward);
    let reverse_json = canonical_json(&reverse);
    assert_eq!(
        forward_json, reverse_json,
        "canonical_json must not depend on BTreeMap insertion/iteration order"
    );

    // The bytes are equal *because* keys are emitted in sorted order — assert
    // that directly so a regression to raw (unsorted) iteration order is caught
    // even in the unlucky case where two orders happen to iterate identically.
    let alpha = forward_json.find("\"alpha\"").expect("alpha key present");
    let beta = forward_json.find("\"beta\"").expect("beta key present");
    let mu = forward_json.find("\"mu\"").expect("mu key present");
    let zeta = forward_json.find("\"zeta\"").expect("zeta key present");
    assert!(
        alpha < beta && beta < mu && mu < zeta,
        "canonical_json must emit object keys in sorted order:\n{forward_json}"
    );
}

/// Defect class (#2145 review): an event serialized in a shape the journal's
/// RECORD decoder does not accept. A unit variant serializes as a bare JSON
/// string, not an object, and
/// `decode_record_json` once rejected every non-object line as `Malformed`
/// (which journal recovery treats as a torn tail). Every event the golden
/// corpus, the witnesses and the determinism corpus produce, which covers every
/// variant the event-shape golden pins, must round-trip through the record
/// codec both bare and enveloped, so no variant shape can be persisted
/// un-replayably.
#[test]
fn every_pinned_event_round_trips_through_the_journal_record_codec() {
    let (_, mut events) = build_golden_corpus();
    events.extend(build_event_witnesses());
    let mut engine = Engine::new();
    engine.set_event_gateway_runtime(false);
    for (now, command) in determinism_corpus::build(0) {
        if let Ok(emitted) = engine.apply_command_at(command, now) {
            events.extend(emitted);
        }
    }
    for event in &events {
        for reference in [None, Some(7)] {
            let line =
                nanobpmn_engine_core::encode_record_json(event, reference).expect("encode record");
            let record = nanobpmn_engine_core::decode_record_json(&line)
                .unwrap_or_else(|e| panic!("{line}: {e:?}"));
            assert_eq!(&record.event, event, "{line}");
            assert_eq!(record.operation_reference, reference, "{line}");
        }
    }
}
