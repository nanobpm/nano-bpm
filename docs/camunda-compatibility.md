# Camunda compatibility — the supported subset

Status: **audit only.** This is an honest snapshot of what Nano executes and
serves today versus Camunda 8 / Zeebe, so that a Camunda user can answer the one
question that decides everything: *"will my app run against this?"* The answer is
"yes, for a well-defined subset — and here is exactly where the edges are."

Audit taken against Nano **v0.18.0** (`server/Cargo.toml`). The REST surface is
generated from the Camunda 8 **Orchestration Cluster API v2** (`spec/rest-api.yaml`,
`info.version: "0.1"`, base path `/v2`). A running node also serves the exact spec
it implements from its **offline Swagger UI at `/swagger`**
(`server/src/console/mod.rs`); that UI is the live source of truth for one binary,
and this document is the narrative around it.

A compatibility document that overclaims is worse than none: it turns a solvable
"not supported yet" into a broken promise discovered at 2am. So every row below is
traceable to code, a spec file, or an ADR — and anything not verified from the
source is marked **unverified** rather than guessed.

## Status vocabulary

| Status | Meaning |
|---|---|
| **executed** | The engine has real runtime semantics; a token advances through it. |
| **served** | (REST) The operation is wired to the embedded engine and returns real results. |
| **partial** | Supported with a documented deviation or a subset of sub-behaviours. |
| **parsed-not-executed** | The XML parser accepts the element, but the runtime ignores it or treats it as a no-op pass-through. **This is the distinction that bites hardest** — the model deploys clean and then silently does not do what it says. |
| **stubbed (501)** | (REST) The route exists but returns `501 Not Implemented`. |
| **unsupported** | Not handled: no runtime semantics. An unmodelled **flow element / event definition** is **rejected at deploy** with an actionable `UnsupportedElement` naming the construct (the `unsupported_elements` validator, #853) — it is *not* silently dropped. |
| **rejected at deploy (matches Camunda)** | Nano rejects the construct at deploy, and so does Camunda 8. Not a gap: a model that deploys on Camunda behaves the same on Nano. |
| **planned** | A committed compatibility target that is not built yet (linked to an ADR/issue). |
| **unverified** | Could not be confirmed from the source at audit time. |

---

## 1. BPMN element coverage

Grounded in `engine-core`. The parser is `engine-core/src/bpmn/` (`walk.rs`
recognizes tags, `build.rs` turns them into the executable model), the
executable element kinds are `ElementKind` in `engine-core/src/model.rs`, and
execution is `engine-core/src/engine/`. Citations name files and functions, not
line numbers, so they survive refactors. A flow element or event definition not
modelled by any parser arm is **rejected at deploy** with an actionable
`UnsupportedElement` (`reject_unmodelled` in
`engine-core/src/validate/unsupported_elements.rs`, #853) — matching Zeebe, which
transforms only known element types and rejects the rest — rather than being
silently dropped. (Genuinely-ignorable non-flow noise — diagram interchange,
documentation, foreign `zeebe:*`/`nano:*` extension children — is still ignored.)

### Tasks

| Element | Status | Evidence |
|---|---|---|
| `serviceTask` | **executed** | `walk.rs` `serviceTask` arm; job created at the `JobCreated` emission in the service-task activation path (`engine/lifecycle.rs`, `engine/jobs.rs`). |
| `businessRuleTask` (DMN) | **executed** | `walk.rs` `businessRuleTask` arm; bound via `zeebe:calledDecision` and evaluated in-engine, no job (`ElementKind::BusinessRuleTask`). |
| `scriptTask` | **executed** | `walk.rs` `scriptTask` arm; two modes, as in Camunda (`build.rs`, `NodeKind::Service` dispatch). With a `zeebe:script` carrying both `expression` and `resultVariable`, it is inline FEEL evaluated on activation, no job (`ElementKind::ScriptTask`). With a `zeebe:taskDefinition` instead, it is a job-based task handled by a job worker, like a service task. **Deviations:** a script task with neither is not rejected at deploy (Camunda rejects it); it becomes a job-based task whose job type is the element id. Inside an ad-hoc sub-process every script task tool is a job-based tool, even one with an inline `zeebe:script` (see `adHocSubProcess` below). |
| `userTask` | **executed** | `walk.rs` `userTask` arm; user-task record + listeners (`engine/user_task.rs`). |
| `sendTask` | **executed** | `walk.rs` `sendTask` arm; a job-based service task, like a message throw with a `zeebe:taskDefinition` (#1168). |
| `manualTask` / `task` | **executed** | Built as the abstract `ElementKind::Task` pass-through: activates and immediately completes. |
| `receiveTask` | **executed** | With a `messageRef`: `walk.rs` `receiveTask` arm builds `ElementKind::ReceiveTask`, which opens a message subscription (name + `zeebe:subscription` correlation key, like a message catch event) and waits until the message correlates (#2751). Boundary events and multi-instance are supported (each multi-instance child subscribes with its own correlation key; the payload is routed as the task's completion variables, so output mappings and `outputElement` see it). A receive task placed directly in an ad-hoc sub-process is rejected at deploy. A receive task **without** a `messageRef` (which Zeebe rejects at deploy) is still an inert pass-through. |

### Gateways

| Element | Status | Evidence |
|---|---|---|
| `exclusiveGateway` | **executed** | `ElementKind::ExclusiveGateway`; routing in `engine/gateway_route.rs`. `default` flow honoured. |
| `parallelGateway` | **executed** | `ElementKind::ParallelGateway`; fork/join (`engine/join_guard.rs`, `engine/join_bookkeeping.rs`). |
| `inclusiveGateway` | **executed** | `ElementKind::InclusiveGateway`; conditional OR-split + synchronising join. `default` flow honoured (#1168). |
| `eventBasedGateway` | **executed** | `ElementKind::EventBasedGateway`; deferred choice (`engine/event_gateway_trigger.rs`). |
| `complexGateway` | **rejected at deploy (matches Camunda)** | No parser arm; `reject_unmodelled` raises `UnsupportedElement`. Zeebe does not support it either. |

### Events

| Element | Status | Evidence |
|---|---|---|
| `startEvent` — none / message / timer / conditional | **executed** | `ElementKind::StartEvent` / `MessageStartEvent` / `TimerStartEvent` / `ConditionalStartEvent`; process-level triggers are registered at deploy (`engine/deploy.rs`), conditional starts fire via `evaluateConditionals`. |
| `startEvent` — signal | **parsed-not-executed** | There is no signal-start element kind: a single signal start builds as a plain start event (usable by `createProcessInstance`), and a broadcast signal does not create an instance (`build.rs`, the `proc_starts` / `is_signal_start` block). |
| `endEvent` (none) | **executed** | `ElementKind::EndEvent`. |
| `endEvent` — terminate | **executed** | `ElementKind::TerminateEndEvent` (`complete_terminate_end`): kills every other active token in its enclosing scope (parallel-split siblings, pending timers, open jobs/subscriptions); a sub-process-scoped one ends only that sub-process scope and the parent continues on the sub-process's outgoing flow. |
| `endEvent` — error | **executed** | `ElementKind::ErrorEndEvent`: throws its `errorCode`, caught like a job-thrown error (error boundary or error event sub-process; exact code beats catch-all); uncaught raises an `UNHANDLED_ERROR` incident. |
| `endEvent` / `intermediateThrowEvent` — message | **partial** | With a `zeebe:taskDefinition` it is a job worker, like `sendTask` (`build.rs` `is_job_worker_message_event`). Without one it is an inert pass-through and does **not** publish a message; publish via the REST `publishMessage`/`correlateMessage` API or a worker. |
| `endEvent` / `intermediateThrowEvent` — signal | **parsed-not-executed** | The signal definition is ignored on throw and end events: the event is a plain pass-through/end and nothing is broadcast. Broadcast with the REST `broadcastSignal` operation instead. |
| `intermediateThrowEvent` (none) | **executed** | `ElementKind::IntermediateThrowEvent` pass-through. |
| `intermediateThrowEvent` / `intermediateCatchEvent` — link | **executed** | `ElementKind::LinkIntermediateThrowEvent` / `LinkIntermediateCatchEvent`; throw/catch names are matched at deploy. |
| `intermediateCatchEvent` — timer / message / signal / conditional | **executed** | `ElementKind::TimerIntermediateCatchEvent` / `MessageIntermediateCatchEvent` / `SignalIntermediateCatchEvent` / `ConditionalIntermediateCatchEvent` (`engine/timers_catch.rs`). |
| `boundaryEvent` — error | **executed** | `ElementKind::ErrorBoundaryEvent`; `engine/boundary.rs`. |
| `boundaryEvent` — timer / message / signal / conditional | **executed** (interrupting + non-interrupting) | `ElementKind::TimerBoundaryEvent` / `MessageBoundaryEvent` / `SignalBoundaryEvent` / `ConditionalBoundaryEvent`; `engine/boundary.rs`. |
| escalation events | **executed** | An `escalationEventDefinition` on an intermediate throw or end event (`ElementKind::EscalationThrowEvent`) raises the code, which propagates up the scope hierarchy to an escalation boundary on a sub-process (`ElementKind::EscalationBoundaryEvent`) or an escalation event sub-process; exact code beats catch-all; interrupting or non-interrupting. An uncaught escalation is **ignored** (no incident), matching BPMN/Zeebe (`raise_escalation_from_throw` in `engine/compensation_escalation.rs`, #1173). Cross-instance (call-activity) propagation is out of scope, consistent with error events. |
| compensation events | **executed** (see the gaps below) | `ElementKind::CompensationBoundaryEvent` (boundary + `isForCompensation` handler joined by an association) and `ElementKind::CompensationThrowEvent` (intermediate throw **and** end event). A throw compensates the **whole scope** it runs in: it runs the handler of every completed compensable activity in that scope, including handlers inside **completed sub-processes** (nested scopes) and every completed **multi-instance** child, and rests until all of them finish. Handlers may be tasks, sub-processes or multi-instance activities. A throw inside a sub-process compensates only that sub-process's scope; one directly in an **event sub-process** also compensates the scope around it, in one completion order (https://github.com/nanobpm/nano-bpm/issues/4798; in a replicated group once every member advertises `event-subprocess-enclosing-compensation-v1`; `engine/tests/event_subprocess_compensation.rs`). A throw with nothing to compensate passes through. A throw whose `compensateEventDefinition` carries **`activityRef`** (#2709, `ElementKind::CompensationActivityThrowEvent`) compensates only the referenced activity (every completed instance of a multi-instance activity; the inner handlers of a referenced sub-process). Deploy validation matches Zeebe's `CompensationEventDefinitionValidator`: the referenced activity must exist, must have a compensation boundary event or be a sub-process, and must be in the throw's scope (or the enclosing scope, for a throw in an event sub-process); `engine/compensation_target.rs`. Compensation subscriptions are carried across **process-instance migration** (`compensation_boundary_type_change` in `engine/migration.rs`). Evidence: `engine/compensation_escalation.rs`, `engine/lifecycle.rs`, tests in `engine/tests/compensation_escalation.rs`. |

Compensation gaps (real, still open — milestone M22):

- **`waitForCompletion` is not validated.** The attribute is not read; a throw
  always waits for its handlers. Nano accepts `waitForCompletion="false"` and
  ignores it, whereas Camunda rejects it at deploy.

Compensation behaviour that **matches Camunda** (both engines reject it, so it
is not a gap): a **compensation event sub-process** (a compensation start event
is rejected at deploy by `reject_unmodelled`).

Other event definitions — `cancelEventDefinition` and any definition on an event
type that does not model it (for example a compensation or escalation **catch**
event) — are rejected at deploy.

### Extension elements

As in Camunda, a child of `extensionElements` is read only in the Zeebe namespace
(`http://camunda.org/schema/zeebe/1.0`), under any prefix. An element of another
namespace is ignored with everything inside it, even when its local name matches a
Zeebe tag (#4831). **Deviation:** a prefix that is not bound to any namespace is
read as Zeebe.

### Job priority

`zeebe:jobPriorityDefinition` on a job-based element or on the process is
**executed** as in Camunda 8.10 (#4663; `engine-core/src/engine/resolve.rs`):

- **Resolution.** The element's own priority wins, then the process default, then
  `0`. A value is a literal or a FEEL expression evaluated when the job is
  created. Any 32-bit integer is valid: another literal is rejected at deploy,
  another expression result raises an incident. This covers service, send, script
  and business rule tasks, and message throw and end events with a
  `zeebe:taskDefinition`. Listener jobs and an ad-hoc sub-process's own jobs have
  priority 0.
- **Order.** Jobs of a type are served highest priority first, then oldest first.
  This holds for polls, long polls, the push stream and jobs moved out of memory.
- **Update and search.** `updateJob` and `updateJobsBatchOperation` set `priority`;
  a waiting job is re-ordered at once, an activated one at its next activation.
  `activateJobs` and `searchJobs` return it, and `searchJobs` filters and sorts by it.

**Deviations:**

- `zeebe:priorityDefinition` on a job-based task still sets its job priority
  (Camunda reads it on user tasks only). It is deprecated: deploying it logs a
  warning, and `zeebe:jobPriorityDefinition` wins when both are present.
- A job created before the upgrade without a declared priority keeps the old
  default, 50, so it is served before new jobs that declare none.
- A job that ended before the upgrade has no stored priority. `searchJobs` returns
  0 for it, sorts it last by `priority` in both directions, and a `priority`
  filter does not match it. A rebuild of the read model gives it the priority the
  journal or snapshot holds, usually 50. A job that threw an error can still be
  updated while its process instance runs, so it keeps its real priority.

The same scenario runs on the Nano server (`server/tests/job_priority_e2e.rs`) and
on live Camunda (`formal/parity/runtime/job-priority.live.test.mjs`).

### Sub-processes and markers

| Element | Status | Evidence |
|---|---|---|
| `subProcess` (embedded) | **executed** | `ElementKind::SubProcess`; scope tree helpers in `engine/flow_scope.rs`. |
| `subProcess triggeredByEvent="true"` (event sub-process) | **executed** | `ElementKind::EventSubProcess { trigger, interrupting }` (`engine/event_subprocess.rs`). Triggers: message, timer, signal, conditional, escalation (interrupting or non-interrupting) and error (interrupting only, as in BPMN). The start must carry exactly one trigger (`build.rs` `resolve_esp_trigger`). A compensation event sub-process is rejected (see above). |
| `multiInstanceLoopCharacteristics` (sequential + parallel) | **executed** | `engine/multi_instance.rs`, `engine/mi_start.rs`; driven by `zeebe:loopCharacteristics inputCollection` (without one the activity runs once). `completionCondition`, `outputCollection` / `outputElement` honoured. |
| `callActivity` | **executed (native child instance)** | A token reaching a call activity spawns a distinct **child process instance** of its `calledElement` / `zeebe:calledElement processId`, linked back via `parentProcessInstanceKey` / `parentElementInstanceKey`, and completes when the child finishes (`engine/call_activity.rs`, #808/#868). Variables cross the boundary per Zeebe parity (#1057): `propagateAllParentVariables` / `propagateAllChildVariables` both default to `true` (child wins on collision); `="false"` narrows each direction, and `zeebe:ioMapping` input/output mappings apply on top. A missing/misdeployed callee raises a recoverable `CalledElementError` incident. Legacy inline expansion (`ProcessDefinition::inline_call_activities`) is kept only for external replay tooling. |
| `adHocSubProcess` | **executed** (see the gaps below) | Container parsed by the `walk.rs` `adHocSubProcess` arm; runtime in `engine/adhoc.rs` ([ADR 0023](adr/0023-adhoc-subprocess-execution-parity.md)). Two modes, as in Camunda: **declarative** — `zeebe:adHoc activeElementsCollection` selects the tools to activate (`eval_adhoc_active_elements`); and **job-worker / AI Agent** — the container carries a `zeebe:taskDefinition`, and its worker completes the container job with `activateElements`, `completionConditionFulfilled` and `cancelRemainingInstances`, so the loop runs turn by turn (`enqueue_adhoc_turn`, `activate_adhoc_tool`, `adhoc_completion_after_tool`). Tools can also be activated over REST with `POST /v2/element-instances/ad-hoc-activities/{adHocSubProcessInstanceKey}/activation` (`activateAdHocSubProcessActivities`). `completionCondition` and `cancelRemainingInstances` (default `true`) are honoured; `outputCollection` / `outputElement` collect each tool's result; on completion the container propagates its `outputCollection` and then applies its own `zeebe:output` mappings, as Camunda does (#4222; a failing mapping raises `IO_MAPPING_ERROR` on the container); tools may be tasks, embedded sub-processes (run by token flow), call activities or **nested ad-hoc sub-processes**. Boundary events on tools (service/user task, call activity and embedded sub-process tools; timer, message, signal, conditional and error, interrupting or not) arm on tool activation; an interrupting boundary releases the tool with no output and continues its execution path through the boundary's inner flows, a non-interrupting one spawns its targets as additional tools (#632; an escalation boundary, or one carrying listeners, on a tool is still rejected at deploy; script, send and business-rule task tools are classified as job-based service-task tools, so their boundaries are armed too; a boundary on any other leaf tool, such as a manual task, is a gap: it is not armed and is dropped at deploy). **Deviation:** a script or business-rule task tool always runs as a job (its job type is the `zeebe:taskDefinition` type, or the element id), so an inline `zeebe:script` or a `zeebe:calledDecision` on a tool is not evaluated in-engine. Pinned by `adhoc_script_send_and_rule_tools_are_job_tools_whose_boundaries_are_kept` (`bpmn/tests.rs`). Deploy rules: at least one activity, no start/end events, `outputCollection` and `outputElement` set together. |

An embedded sub-process is a tool of a nested ad-hoc sub-process as it is of a
top-level one: its body runs by token flow
(https://github.com/nanobpm/nano-bpm/issues/4729). During a rolling upgrade, a
definition with such a tool is refused with a retryable `503` until every member
advertises `adhoc-nested-subprocess-v1`, and a downgraded binary refuses storage
that holds one ([cluster version 25](upgrading/cluster-version-25.md)). Pinned by
`engine/tests/adhoc_nested_subprocess.rs`.

A process instance modification cannot create a tool in a running ad-hoc
sub-process that takes part in compensation, or in a nested one, neither directly
nor by activating an element inside a tool that is not running: it is rejected,
because only the ad-hoc activation path registers the tool with its container.
Activating an element inside a running tool works. **Gap:** in any other
top-level ad-hoc sub-process the modification is still accepted, as in earlier
releases, and the tool runs without the container's inner flows and output
collection. Rejecting it there needs a replicated marker, so that replicas of
different versions decide the same.

Compensation inside an ad-hoc sub-process is **executed**
(https://github.com/nanobpm/nano-bpm/issues/633). As in Camunda, a completed tool
records its compensation subscription in its own inner instance, and the inner
instance and the container each record a scope subscription. A throw inside the
container therefore compensates only its own execution path, and a throw in the
enclosing scope reaches every tool once the container has completed. Cancelled
paths, and an interrupted container, drop their subscriptions. An
`isForCompensation` activity wired to a compensation boundary is a handler, not a
tool: it cannot be activated by id. During a rolling
upgrade, a definition using any of this is refused with a retryable `503` until
every member advertises `adhoc-compensation-v1`, and a downgraded binary refuses
storage that holds one ([cluster version 24](upgrading/cluster-version-24.md)). Pinned by
`engine/tests/adhoc_compensation.rs`.

**Deviation:** Camunda rejects an activation (`INVALID_STATE`) once the ad-hoc
sub-process is no longer active, for example while its `end` listeners run. Nano
accepts it: the container waits for the new tool, then runs its `end` listeners
again before it completes (#4779). The same holds while the completion is parked
on an incident: once that is resolved, the container completes when the new tool
ends, and an agent gets no further job
(https://github.com/nanobpm/nano-bpm/issues/4785). In a replicated group this holds once
every member advertises `adhoc-completion-wait-v1`. Pinned by
`engine/tests/adhoc_completion_wait.rs` and `engine/tests/adhoc_compensation.rs`.

A nested ad-hoc sub-process whose result the outer one refuses (its
`outputCollection` is not a list) stays open with an incident. Resolving it
completes the nested one as a container, also when it had cancelled its remaining
instances (https://github.com/nanobpm/nano-bpm/issues/4768). In a replicated group
this needs the same capability. Pinned by `engine/tests/adhoc_nested_redrive.rs`.

The `end` execution listeners of a nested ad-hoc sub-process are **executed**
(https://github.com/nanobpm/nano-bpm/issues/4862). As in Camunda they run before
its result reaches the outer one, and after its output mappings, also when it
cancels its remaining instances. If the outer `outputCollection` is not a list,
the incident is raised after them, and resolving it does not run them again. A
tool activated while that incident is open resolves it: once the tool is done, the
listeners run again and the result is handed over again. **Gap:** a `start` listener on a nested
ad-hoc sub-process is still rejected at deploy, like any listener on another tool.
During a rolling upgrade, such a definition needs every member to advertise
`adhoc-nested-end-listeners-v1`, and a downgraded binary refuses storage that
holds one ([cluster version 28](upgrading/cluster-version-28.md)). Pinned by
`engine/tests/adhoc_nested_end_listeners.rs`.

An event sub-process directly inside an ad-hoc sub-process is **executed**
(https://github.com/nanobpm/nano-bpm/issues/4717). As in Camunda it is not a tool:
neither it nor its body can be activated by id. Its trigger is armed while the
container is active, per multi-instance child, and a running one keeps the
container open. A non-interrupting one runs next to the agent and the tools; an
interrupting one cancels the container's job and tools and resolves their
incidents, and the container completes when it ends. Errors and escalations of
the tools reach it before the container's own boundary events. It catches nothing
once the container's `end` listeners have started. Its own `start` and `end`
listeners run. Cancelling the
remaining instances (the default when the completion condition is met) cancels a
running one too. Compensation and escalation throws are allowed inside it.
As in Camunda, a compensation throw in it whose `activityRef` names a completed
tool runs no handler: the tool's subscription is in its own inner instance.
Without an `activityRef` it compensates the finished tools too, as in any event
sub-process it compensates the enclosing scope
(https://github.com/nanobpm/nano-bpm/issues/4798). During a rolling upgrade, such
a definition needs every member to advertise `adhoc-event-subprocess-v1`, and a
downgraded binary refuses storage that holds one ([cluster version 27](upgrading/cluster-version-27.md)). Pinned by
`engine/tests/adhoc_event_subprocess.rs`.

| Element | Status | Evidence |
|---|---|---|
| `transaction` sub-process | **unsupported** (rejected at deploy) | No parser arm; `reject_unmodelled`. |

### Flow

| Element | Status | Evidence |
|---|---|---|
| `sequenceFlow` (with FEEL condition + default) | **executed** | Flows in `model.rs`; condition routing in `engine/gateway_route.rs`. |

### Engine element-kind index (drift-guarded)

Every executable element kind in the canonical registry (`ElementKind` in
`engine-core/src/model.rs`, one entry per variant) appears
below, mapped to the BPMN construct this section documents it under. The test
`compatibility_doc_lists_every_element_kind` in `engine-core/tests/compatibility_doc.rs`
fails when this list and the registry disagree, so a new element kind cannot
land without this document being updated.

<!-- element-kinds:begin -->
| Engine kind | BPMN construct |
|---|---|
| `startEvent` | none / signal `startEvent` |
| `endEvent` | none `endEvent` |
| `terminateEndEvent` | terminate `endEvent` |
| `errorEndEvent` | error `endEvent` |
| `serviceTask` | `serviceTask`, `sendTask`, job-worker message throw/end, the `adHocSubProcess` container (its tools are catalogued on `ProcessDefinition::adhoc`) |
| `businessRuleTask` | `businessRuleTask` |
| `userTask` | `userTask` |
| `exclusiveGateway` | `exclusiveGateway` |
| `parallelGateway` | `parallelGateway` |
| `inclusiveGateway` | `inclusiveGateway` |
| `eventBasedGateway` | `eventBasedGateway` |
| `errorBoundaryEvent` | error `boundaryEvent` |
| `timerIntermediateCatchEvent` | timer `intermediateCatchEvent` |
| `timerBoundaryEvent` | timer `boundaryEvent` |
| `messageIntermediateCatchEvent` | message `intermediateCatchEvent` |
| `messageBoundaryEvent` | message `boundaryEvent` |
| `messageStartEvent` | message `startEvent` |
| `timerStartEvent` | timer `startEvent` |
| `conditionalStartEvent` | conditional `startEvent` |
| `subProcess` | `subProcess` |
| `eventSubProcess` | `subProcess triggeredByEvent="true"` |
| `escalationThrowEvent` | escalation `intermediateThrowEvent` / `endEvent` |
| `escalationBoundaryEvent` | escalation `boundaryEvent` |
| `intermediateThrowEvent` | none `intermediateThrowEvent`, `receiveTask` without `messageRef`, inert message/signal throw |
| `receiveTask` | `receiveTask` with `messageRef` (#2751) |
| `linkIntermediateThrowEvent` | link `intermediateThrowEvent` |
| `linkIntermediateCatchEvent` | link `intermediateCatchEvent` |
| `task` | `task`, `manualTask` |
| `scriptTask` | `scriptTask` |
| `callActivity` | `callActivity` |
| `signalIntermediateCatchEvent` | signal `intermediateCatchEvent` |
| `signalBoundaryEvent` | signal `boundaryEvent` |
| `conditionalIntermediateCatchEvent` | conditional `intermediateCatchEvent` |
| `conditionalBoundaryEvent` | conditional `boundaryEvent` |
| `compensationBoundaryEvent` | compensation `boundaryEvent` |
| `compensationThrowEvent` | compensation `intermediateThrowEvent` / `endEvent` |
| `compensationActivityThrowEvent` | compensation `intermediateThrowEvent` / `endEvent` with `activityRef` |
<!-- element-kinds:end -->

---

## 2. DMN / FEEL

Nano ships a **real recursive-descent FEEL engine** (`engine-core/src/feel/`)
driving a DMN decision-table evaluator (`engine-core/src/dmn/eval.rs`) — not a
string approximation. Coverage is near-complete for the constructs real DMN tables
and literal expressions use (~110 builtins, including the full Allen interval
algebra). Business-rule tasks bound via `zeebe:calledDecision` evaluate **in-engine,
no job** (`ElementKind::BusinessRuleTask`).

The full construct-by-construct breakdown is not duplicated here — see the
dedicated **[DMN / FEEL parity audit](dmn-feel-parity-audit.md)**, which lists every
supported unary test, expression form, and builtin with citations, and the small
remaining gaps.

When a native DMN engine milestone is signed, it is dedicated to Sebastian Menski
(creator of Camunda's `engine-dmn`), per the engineer-signature naming discipline
(the `businessRuleTask` arm in `engine-core/src/bpmn/walk.rs`).

---

## 3. Agentic / AI-Agent elements

Nano supports the Camunda `AgentInstance` and `AgentHistory` record lifecycle
without hosting the worker's reasoning loop. A `serviceTask` marked
`aiAgentTask` or `external` remains an ordinary job-backed service task, preserving
its task-definition routing, retries, priority, custom headers and linked
resources (including prompts). An `aiAgentSubProcess` marker likewise does not
replace the ad-hoc container's ordinary job-worker behavior.

The canonical public contract is Camunda's REST specification source, not the
asynchronously published documentation. The vendored copy in `spec/` is
byte-identical to the upstream tree at the commit pinned in
[`spec-patches/upstream.json`](../spec-patches/upstream.json) (currently
camunda/camunda `main`, the 8.10 line); Nano's local additions are applied at
build time from `spec-patches/patches.yaml`. CI verifies the pin with
`node scripts/vendor-spec.mjs --check`, and re-vendoring is
`node scripts/vendor-spec.mjs <commit>`. Every request field of a served
operation is triaged in `spec-patches/request-fields.txt` (guarded by
`server/src/request_field_guard.rs`), so fields Nano accepts but does not yet
act on are listed there as `unhonoured #<issue>`.

Activation creates the job, **not** an AgentInstance. Job leasing is independent
of the agent marker: a worker requests `withLease: true` to receive a fresh,
opaque `jobLeaseToken`. Omission, `null`, or `false` selects non-leasing
activation, whose response contains `jobLeaseToken: null`. This applies to all
job kinds, including execution and task listeners. Once leased, a job remains
eligible only for leasing workers, including after failure or timeout.

For a leased job, completion, failure, and error commands require its matching
`jobLeaseToken`; missing or stale tokens are rejected with HTTP 409. Job property
updates may omit the token for operator updates, but a supplied token is checked.
Expiry alone does not supersede the token: the previous worker can finish until
a subsequent activation replaces it.

**A listener job cannot throw a BPMN error (#4839).** As in Camunda, throwing an
error for an execution or task listener job is rejected with `INVALID_STATE`
(HTTP 409), and no boundary event or event sub-process catches it. The job keeps
its lock and retries, so the worker can still complete or fail it. In a
replicated group this holds once every member advertises
`listener-job-error-rejection-v1`; see the
[upgrade note](upgrading/listener-job-errors.md). Pinned by
`engine/tests/listener_job_error.rs`.

**`end` listeners of a cancelling ad-hoc sub-process (#4853).** As in Camunda, an
ad-hoc sub-process that completes by cancelling its remaining instances (the
agent reports `completionConditionFulfilled`, the completion condition is met, or
`cancelRemainingInstances` is requested) runs its `end` execution listeners
before the next element starts. **Deviation:** Camunda rejects a cancel request
once the sub-process is completing. Nano accepts it: an open `end` listener job
keeps running if nothing else is left, otherwise the rest is cancelled and the
`end` listeners start again. In a replicated group this
holds once every member advertises `adhoc-cancelled-end-listeners-v1`; see the
[upgrade note](upgrading/adhoc-cancelled-end-listeners.md). Pinned by
`engine/tests/adhoc_cancelled_end_listeners.rs`.

**Lease-token parity and idempotent settlement replay (#1181).** Since #1137,
Nano mints an opaque, deadline-independent `nano-lease:<hex>` token per leased
activation (`engine-core/src/lease.rs`), matching Camunda's
`LeaseTokens.generate()`: the token is not derived from the job deadline and
clients must not parse it. Nano additionally uses that token as the
**settlement idempotency key**: once a complete, fail, or throw-error command
settles a leased job, re-sending that command with the recorded token (for
example, a worker retry after a lost response, from any replica or host) is a
no-op success rather than a conflict. Camunda returns 404/409 for such a
replay; this is a deliberate superset, so a client written against Camunda
keeps working against Nano. A settlement bearing a stale or superseded fence
(a token replaced by a later activation) is still rejected with HTTP 409.

> **Naming (Camunda 8.10 rename, #1283).** Upstream renamed the job lease token
> at the API boundary to `jobLeaseToken` everywhere (previously `leaseToken` on
> job activation/commands and `jobLease` on agent-instance requests/history).
> Nano now implements the `jobLeaseToken` name. During a transition window, the
> pre-8.10 names are still accepted on requests, and `jobLease` is still emitted
> alongside the new name on agent-instance history. The `activateJobs`
> `jobs[].leaseToken` response alias was removed (#3230): read `jobLeaseToken`. If a
> request supplies both the new and the legacy name with different values it is
> rejected with HTTP 400. Migrate to `jobLeaseToken`; the legacy aliases will be
> removed once every deployed worker has moved.

Agent CREATE requires `elementInstanceKey`, `jobKey`, `jobLeaseToken`, and
nonempty `history`. CONFIGURATION history establishes the definition and limits;
there are no top-level CREATE definition/limits fields. Repeated CREATE is a
conflict, not an upsert. UPDATE requires the three attribution fields and permits
status and history changes, rather than top-level metric/tool patches. The agent
request's `jobLeaseToken` carries the activation's opaque token; it is not a
deadline or a client-parsed number.

History remains pending until job resolution. Completion commits the winning
attempt and discards superseded attempts; failure and timeout do not themselves
commit or discard it. Metrics derive from accepted history, with duplicates
excluded. Agent completion follows process-instance cleanup, not a worker-facing
REST completion operation.

Legacy serialized `AgentTask` elements remain readable and are normalized to
marked service tasks on deployment, replay and snapshot loading.

---

## 4. REST v2 API surface

The whole Orchestration Cluster v2 surface is **routable**; operations not wired to
the engine return `501 Not Implemented` through a shared handler
(`handle_error` in `server/src/main.rs`). The authoritative, **checked-in** registry of served
operations is the `OVERRIDES` map in the stub generator
(`scripts/gen-stub-server.py`): at build time it generates
`server/src/stub_impls.rs` (git-ignored), where each REST trait method either
delegates to a real `*_impl` handler (served) or returns `Err(())` → 501. The
served set below is the `OVERRIDES` map; the handlers are the checked-in
`*_impl` functions in `server/src/main.rs`, `server/src/rest/` and
`server/src/search/`.

### Served (wired to `engine-core`)

| Group | Operations served | Notes |
|---|---|---|
| **Deployment** | `createDeployment` (deploy BPMN/DMN resources) | Idempotent redeploy (byte-identical → version reuse), mirroring Zeebe. `create_deployment_impl` (`OVERRIDES` module `resource`). |
| **Process instances** | `createProcessInstance` (incl. `awaitCompletion` create-with-result), `cancelProcessInstance`, `deleteProcessInstance`, `suspendProcessInstance`, `resumeProcessInstance`, `migrateProcessInstance`, `modifyProcessInstance`, `getProcessInstance`, `searchProcessInstances` | `create_process_instance_impl` (awaitCompletion + `fetchVariables`). **Deviation:** on `awaitCompletion` timeout Nano returns `200` + `processCompleted:false` (poll), not Camunda's `504`. |
| **Jobs** | `activateJobs` (long-poll), `completeJob`, `failJob`, `throwError`, `updateJob`, `searchJobs`, `updateJobsBatchOperation`, job statistics (global, by type, by worker, time series, errors) | `*_job*_impl` handlers. |
| **Messages** | `publishMessage`, `correlateMessage`, `searchMessageSubscriptions`, `searchCorrelatedMessageSubscriptions` | `publish_message_impl`, `correlate_message_impl`. |
| **Incidents** | `getIncident`, `resolveIncident`, `searchIncidents` | `*_incident_impl` handlers. |
| **Decisions** | `evaluateDecision`, get definition + **XML**, get requirements + **XML**, get instance, delete instance, search (definitions / requirements / instances) | `*_decision_*_impl` handlers; DMN evaluated in-engine. |
| **Process definitions** | `getProcessDefinition`, get **XML**, `getStartProcessForm`, `searchProcessDefinitions`, `suspendProcessDefinitions`, `resumeProcessDefinitions` | `rest/process_definitions.rs` `get_process_definition_xml_impl`; `search/process.rs` `search_process_definitions_impl`. |
| **Element instances** | `getElementInstance`, `activateAdHocSubProcessActivities` (`POST /v2/element-instances/ad-hoc-activities/{adHocSubProcessInstanceKey}/activation`, see §1), `searchElementInstances` (incl. `$or`), `searchElementInstanceIncidents`, `searchElementInstanceWaitStates`, set/create variables, `getVariable`, `searchVariables` | `rest/elements.rs` `get_element_instance_impl`; `search/` `search_element_instances_impl` / `search_element_instance_incidents_impl` / `search_element_instance_wait_states_impl`. Element instances are projected into the read model from the engine's per-element lifecycle events (`ElementActivating`/`ElementActivated`/`ElementCompleted`; process-scope `ProcessInstanceTerminated` terminates still-active elements). Wait states are derived from the jobs read model (`JOB`, an activatable job) and a dedicated message-subscription read model (`MESSAGE`, an open message catch). `searchElementInstanceIncidents` returns incidents of the element instance and its scope-subtree descendants (transitive `scope_key` closure). `rootProcessInstanceKey` is the top-level ancestor of the instance: call activities spawn real child process instances, and the root is found by walking the parent chain (`root_process_instance_key` in `read-model/src/store.rs`), so it equals `processInstanceKey` only for a top-level instance — matching Camunda. **Deviations:** records written before `element-lifecycle-instants-v1` carry no `startDate`/`endDate` instant, so those elements keep their projection time (#4906, [upgrade note](upgrading/element-instance-dates.md); later ones are dated from the log, identically on every replica); the `type = UNKNOWN` fallback is defensive only (unreachable at runtime — every runtime element id is in the deployed model); `startDate`/`endDate` filters are not yet honoured. |
| **User tasks** | get, search, `assign`, `unassign`, `complete`, `update`, `getUserTaskForm`, `getFormByKey` | `*_user_task_impl` handlers. |
| **Batch operations** | `getBatchOperation`, `searchBatchOperations`, `searchBatchOperationItems`, `suspendBatchOperation`, `resumeBatchOperation`, `cancelBatchOperation`; process-instance batches (cancel, delete, resolve incidents, migrate, modify) | `*_batch_operation*_impl` handlers. |
| **Resources** | `getResource`, `getResourceContent`, `getResourceContentBinary`, `searchResources`, `deleteResource` | `*_resource*_impl` handlers. |
| **Signals** | `broadcastSignal` | `broadcast_signal_impl`. |
| **Audit log** | `searchAuditLogs`, `getAuditLog`, `searchUserTaskAuditLogs` | `main.rs` `*_audit_log*_impl` over `nano-search/src/audit_log.rs` and the read-model `audit_logs` projection (#2705). See §5 *The user-operations audit log* for the deviations. |
| **Conditionals** | `evaluateConditionals` | Fires conditional start events. |
| **Agent instances** | `createAgentInstance`, `getAgentInstance`, `updateAgentInstance`, `searchAgentInstances`, `searchAgentInstanceHistory` | See §3. |
| **Identity** (#2702) | Users, groups, roles, tenants, mapping rules, authorizations: create / get / update / delete / search; every membership assign / unassign (users, clients, groups, roles, mapping rules to groups, roles and tenants) and its search; `getAuthentication` (`GET /v2/authentication/me`) and `searchOwnAuthorizations` | `server/src/identity_api.rs` over `nano-search/src/identity/` (request → `Command::Identity`, state → response, searches with filter, sort and paging), shared with the in-browser engine's `handle()` gateway. Every operation of the identity tags is delegated by derivation (`IDENTITY_MODULES` in `scripts/gen-stub-server.py`) and contract-validated. See §5 *Identity REST deviations*. |
| **Cluster** | `getTopology` | `get_topology_impl` (`OVERRIDES` module `cluster`) over `server/src/live_topology.rs` (#4888). Reports what the gateway you ask knows, like Camunda's: a broker it does not hear from is left out of `brokers` (`clusterSize` still counts it), a partition without a known leader has no `leader` entry, and a replica whose health is not known is `unhealthy` (`dead` is never reported). A stopped broker is left out after about 5 seconds. `state` is always `active`: it is the state in the cluster configuration, which does not change at runtime. During a rolling upgrade, a broker of a release that does not report its replicas is `unhealthy`. |
| **Cluster variables** | create / update / get / delete / search (global and tenant-scoped), incl. the `SECRET_REFERENCE` kind | `rest/cluster_admin.rs` `*_cluster_variable_impl` (#1296). A `SECRET_REFERENCE` value is stored and returned as its `camunda.secrets.<name>` reference text — create/get/search never resolve it, and nothing resolved is ever written to the journal, a snapshot, events or instance variables. **Job activation (#1640):** trusted references are resolved into the activated-job payload only (`server/src/secrets.rs`, one choke point for REST, stream, Raft and peer activation). Trusted = a job element's `zeebe:input` mapping whose FEEL source is structurally a `camunda.secrets.<name>` literal path or a direct read of a `SECRET_REFERENCE` cluster variable (the same fail-closed attribution as `referencedSecrets`). Trust is captured **when the input mappings run** and journaled on `JobCreated` as `secret_provenance` (target path + secret names, never plaintext); activation never re-derives it from the live cluster variables. Resolution happens only at that exact target path. References from process/request variables, a process or parent-scope variable shadowing a `SECRET_REFERENCE` root, JSON-kind cluster variables (including a JSON-kind tenant variable shadowing a trusted global), static (non-`=`) mapping literals, the bare cluster-variable overlay, a sibling path holding equal text, or a target overwritten by a later untrusted mapping stay reference text. Jobs created on a deferred path (start execution listeners, incident re-drive, multi-instance / ad-hoc children) and jobs journaled before #1640 carry no provenance and resolve nothing (fail closed). Secret store: env-pointer (ADR 0027 §5) — secret `<name>` is env var `NANOBPMN_SECRET_<name>` (prefix overridable via `NANOBPMN_SECRET_ENV_PREFIX`), store id `default`. **Operator opt-in (#2303):** resolution is OFF by default while the API is unauthenticated — set `NANOBPMN_SECRET_RESOLUTION_ENABLED=true` to enable it; when off, activated jobs carry the unresolved reference text (no incident) and startup logs why. When enabled, a missing secret raises an incident on the element (job failed with no retries) with Zeebe's message: *Failed to resolve secret '<name>' from default. Ensure the secret exists and the store is available, then resolve the incident to retry.* |
| **Expression** | `evaluateExpression` (`POST /v2/expression/evaluation`) | `rest/elements.rs` `evaluate_expression_impl` (#908, #1296). As in Camunda, only an expression with a leading `=` is FEEL; any other value is a static literal returned as its own text, never parsed (#3208). Stateless FEEL evaluation against the request-body variables layered over the cluster variables. **`referencedSecrets` semantics are deliberately conservative (fail-closed, PR #1636 round-8):** a secret is reported only when the expression's result is *structurally* a trusted reference — (1) a bare `camunda.secrets.<name>` literal path as the whole result, (2) a direct read (name, member path, or numeric index) of a `SECRET_REFERENCE`-kind cluster variable whose selected value carries the reference, or (3) a list/context literal composed of those. Anything else — a conditional, a call, an operator, a filter, a concatenation — reports nothing, even when its result happens to be a trusted reference's text. This chooses false negatives over false positives: an unreported reference stays unresolved (visible and safe), while an untrusted request-body value reported as trusted would let caller-side secret resolution be steered by attacker-controlled input (an exfiltration vector). A reference string arriving via a request-body or JSON-kind variable is never trusted, even when its text matches a trusted reference. |

### Stubbed (501) or absent

| Group | Operation(s) | Status |
|---|---|---|
| Process definitions | all statistics endpoints | **stubbed (501)** (not in `OVERRIDES`) |
| User tasks | search user-task variables | **stubbed (501)** |
| Setup | `createAdminUser` | **stubbed (501)** — Nano bootstraps admins from `[security.initialization]` (§5). |

### Deliberate response extensions

Nano adds a few response fields that the upstream spec does not declare. They are
deliberate nano extensions, declared in `spec-patches/patches.yaml` (the single
source of truth), so a strict response-schema validator run against the
**upstream** spec (for example the suite generated by
[camunda/api-test-generator](https://github.com/camunda/api-test-generator))
reports them as undeclared. Any other undeclared field is a real defect.

The allowance is derived from the overlay. `node scripts/nano-response-extensions.mjs
--out allowance.json` lists it (`{ "<schema>": ["<field>", ...] }`), but that list
is for people: the generator's validator,
[camunda/assert-json-body](https://github.com/camunda/assert-json-body), has no
allowance input. It flags (`[EXTRA]`) every field missing from the
`responses.json` it extracts from a spec, keyed by route rather than schema name
(#3232). Give it the allowance as a spec instead:

```bash
node scripts/nano-response-extensions.mjs --apply-to-spec <upstream-spec-dir> --out nano-spec
npx assert-json-body extract --specFile=nano-spec/rest-api.yaml
```

`--apply-to-spec` copies the upstream multi-file spec and declares only the fields
below (and the `NanoEngineInfo` schema that `nano` references), copied unchanged
from the overlay. Every other undeclared field is still flagged, including one
nested in an extension (for example `/nano/bogus`). Verified against
assert-json-body 1.8.1: with the upstream schema, `processCompleted` and `nano` fail
as `[EXTRA]`. With the derived schema they pass. The retired `jobs/0/leaseToken`
alias is not declared, so the derived schema still rejects it.
`scripts/assert-json-body-consumer.test.mjs` runs these cases in CI with the
consumer's own validator (assert-json-body pinned to 1.8.1 in
`scripts/package.json`, extracting from both specs).
`scripts/nano-response-extensions.test.mjs` keeps this table, the allowance and
the overlay in sync.

| Schema | Field | Operation(s) | Why |
|---|---|---|---|
| `CreateProcessInstanceResult` | `processCompleted` | `createProcessInstance` | Tells the caller whether the instance completed (an `awaitCompletion` timeout returns `200` + `false`, not `504`). |
| `AgentInstanceHistoryItemResult` | `jobLease` | `searchAgentInstanceHistory` | Deprecated alias of `jobLeaseToken`, kept for workers that still read it. (The `activateJobs` `leaseToken` alias was retired in https://github.com/nanobpm/nano-bpm/issues/3230.) |
| `BrokerInfo` | `nanoObserver` | `getTopology` | Optional; `true` on a non-voting observer broker ([ADR 0072](adr/0072-observer-nodes.md)), which lists every partition as `follower`. |
| `Partition` | `nanoReplicationLag` | `getTopology` | Optional; an observer replica's Raft lag in log entries ([ADR 0072](adr/0072-observer-nodes.md)), reported by the partition leader. |
| `TopologyResponse` | `nano` | `getTopology` | Optional; its presence tells an SDK it talks to a nanobpmn gateway (Falcon upgrade). |
| `JobSearchResult` | `fetchedVariables` | `searchJobs` | The worker's declared read-set (#986), engine-native read provenance. |
| `UsageMetricsResponse` | `incomplete` | `getUsageMetrics` | Optional; `true` when the window starts before the usage ledger's coverage, so counts may omit older usage (https://github.com/nanobpm/nano-bpm/issues/3278). |
| `UsageMetricsResponse` | `coverageStartTime` | `getUsageMetrics` | Optional; with `incomplete`, the earliest instant (minute-aligned, the latest across partitions) from which every partition's usage ledger is complete. After an upgrade from a release without the ledger, or after a timestamp-free assignment, each partition derives it from replicated data when `usage-metrics-v1` activates: the minute after the later of the activation and its newest recorded usage. Usage before it stays uncounted; absent while any partition has no such start yet (https://github.com/nanobpm/nano-bpm/issues/4426). |

---

## 5. Operational differences that change behaviour

These are not missing features — they are places where a **supported** operation
behaves differently enough that a client written against Camunda must know.

### `503 RESOURCE_EXHAUSTED` at the ceiling

A client that has never seen a `503` from Camunda **will** meet one here.
`createProcessInstance` sheds with `503 RESOURCE_EXHAUSTED` when the engine
saturates (`server/src/backpressure.rs`, `create_process_instance_impl`). The SDK reads this as a
backpressure signal and answers with a retry backoff; a hand-rolled client must do
the same. This is intrinsic to Nano's self-optimizing design, not a fault.

### SLA mode — the one behavioural knob

`NANOBPMN_SLA_MODE` chooses what happens at the capacity ceiling
(`server/src/backpressure.rs`, [ADR 0013](adr/0013-sla-modes-and-varstore-wal-bounding.md)):

- **`latency`** (default) — shed admission (`503`) to keep accepted work fast.
- **`admission`** — keep starting instances; latency and backlog grow (bounded only
  by memory-safety rails).

It is switchable at runtime, cluster-wide. [ADR 0021](adr/0021-process-sla-as-a-first-class-abstraction.md)
tracks unifying this with `zeebe:jobPriorityDefinition` job priority into a declared
per-process SLA.

### Per-definition admission (Tier-2) is observe-only by default

ADR-0020's Tier-2 compressor can shed `createProcessInstance` for a *specific*
process definition whose in-flight backlog outgrows its end-to-end latency budget
(`503 RESOURCE_EXHAUSTED`, per process definition). **It is observe-only by
default** (`NANOBPMN_TIER2` unset): the per-definition pressure is always computed
and exported as `nanobpm_tier2_pressure{proc}`, but no create is rejected unless
the operator opts in with `NANOBPMN_TIER2=on`.

This matters for C8 parity: a **backlog with no workers draining** (a batch
pre-create, workers deployed after the process starts receiving instances, a
worker outage) is a legitimate pattern Camunda 8 accepts, and it cannot meet any
latency budget however slowly instances arrive — so an on-by-default Tier-2
rejected it and never recovered (issue #1532). The exporter memory-safety
rails still shed genuine overload in every mode, and the Tier-1 engine-saturation
guard sheds on its raft-log fsync-latency input only in latency SLA mode (that
input is disabled in admission mode); only the per-definition latency-SLA shed is opt-in, pending ADR-0021's
latency-causal shed predicate.

### Durability tiers

Two orthogonal, explicit durability choices ([ADR 0003](adr/0003-write-path-durability-tiers.md)):
`NANOBPMN_DURABILITY=sync|async` (local journal fsync) and
`NANOBPMN_REPLICATION=quorum|leader-durable` (the Kafka `acks=all` vs `acks=1`
analogue for the command log). Default is fully durable (quorum + sync). An
acknowledgement's meaning — and what a node crash costs — is set by these; the
[README "Durability and recovery"](../README.md#durability-and-recovery) and
[USERGUIDE "Tune durability and performance"](../USERGUIDE.md#tune-durability-and-performance)
sections cover the trade in depth.

### Consistency

The search/read endpoints are served from a read model that is **eventually
consistent** with the write path; a create followed immediately by a search may not
yet reflect the new instance. See [README "Read model and consistency"](../README.md#read-model-and-consistency).

### Offset paging is capped at a maximum result window

Like Camunda 8 search, offset paging has a maximum result window: on every
`POST /v2/**/search` route, a request whose `page.from + page.limit` exceeds
**10000** (`limit` defaults to 100) is refused with `400` and a problem detail
pointing to cursor paging. Page past the window with `page.after` /
`page.before` (the `endCursor` / `startCursor` of the previous page), whose
cost does not grow with depth. The limit is one constant
(`MAX_RESULT_WINDOW` in `read-model/src/query/mod.rs`), shared by the gateway
guard (`server/src/search_window.rs`) and the read model's cost-scaling guard,
which measures a page at the deepest allowed offset (#3984).

### `operationReference` on cross-partition records — Nano is correct where Zeebe is not

A command's `operationReference` is stamped on **every** record it produces
(#1556, #1603) — including the records its **routed cross-partition follow-ups**
produce on *other* partitions and nodes (#1600): the canonical
message-subscription open/close on the correlation-key hash partition, the
routed correlation that advances a parked token on the instance's partition, a
message-start dispatch, the peer-side apply of a fanned-out publish, and the
durable deployment copies a peer journals from an `InstallDeployment`
broadcast. Zeebe does **not** propagate the reference across its partition
boundary (camunda/camunda#67542: `MESSAGE_CORRELATION:CORRELATED` on a remote
partition, distributed `SIGNAL:BROADCASTED` / `DEPLOYMENT:CREATED` carry none),
so on this point Nano deliberately diverges from Zeebe's *observable* output —
a client correlating by `operationReference` sees the whole cascade, not just
the owning partition's records. The reference rides the intra-cluster Falcon
frames (`PublishMessage` / `RouteSubscription` / `InstallDeployment`) as an
additive field, so a mixed-version cluster during a rolling upgrade simply
decodes it as absent (the legacy unreferenced behaviour) on older peers.

---

### Identity entities are engine state (ADR 0071, #2701)

Users, groups, roles, tenants, mapping rules, authorizations and their
memberships are replicated engine state (`Command::Identity`,
`Event::IdentityChanged`), written on partition 0 and distributed to every
partition like a deployment. The commands, rejections (`INVALID_ARGUMENT`,
`NOT_FOUND`, `ALREADY_EXISTS`, `INVALID_STATE`, and `NULL_VAL` for blank
mapping-rule fields, answered 400 as Camunda's gateway does), their check
order, default tenant `<default>` and default roles (`admin`,
`readonly-admin`, `connectors`, `app-integrations`, `rpa`, `task-worker`)
follow Camunda 8.9: the protected default roles (all but `readonly-admin`)
cannot be updated or deleted nor their authorizations deleted
(`INVALID_STATE`), and are members of `<default>`. Deviations:

- **The default tenant cannot be deleted** (`INVALID_ARGUMENT`). Camunda's
  `TenantDeleteProcessor` has no such guard; Nano keeps it because every
  single-tenant resource belongs to `<default>`, so deleting it would orphan
  them.
- **Users are never required to exist in the engine** (Camunda's
  `isCamundaUsersEnabled` is false): no Nano provider authenticates against
  engine users, so, as with Camunda under OIDC, a user named as an
  authorization owner or resource, or added as a member, may live in the
  identity provider. The engine implements the check
  (`Command::Identity.local_users_enabled`) for when one does.

- **Initialization config** is `[security.initialization]` in the TOML file
  (Camunda `camunda.security.initialization`), off by default. It also
  migrates `[[security.authorizations.grants]]`, the basic users file and the
  static token groups/tenants (table in `docs/security/authorizations.md`).
- **`admins` is required.** Camunda creates a default `demo` admin when none
  is configured; Nano refuses to initialize (fail closed, error logged, the
  gateway grant checks stay in force).
- **Password hashes are argon2id** (the basic provider's format), not
  Camunda's bcrypt; they ride the replicated log and are stripped from every
  export.
- **Owner type `TENANT`** is accepted and stored on authorizations, so
  migrated tenant-owned grants are preserved (and deleted with their
  tenant), but, as in Camunda (`AuthorizationScopeStateAdapter` resolves only
  `USER`/`CLIENT`/`GROUP`/`ROLE`/`MAPPING_RULE` owners), they never grant
  access in the engine authorization check (`ResolvedCaller::owns`). Grant
  tenant members access through a group or role instead.
- **Mapping rules** are stored and joinable, and matched against the
  command's token claims by the engine authorization check (#2828).
- **Engine authorization deviations (#2828).** Under the replicated
  enforcement policy the engine checks each client command as Camunda's
  processors do (see `docs/security/authorizations.md`), with these
  differences: job activation is not filtered by process permission (the
  gateway grant still gates it); signal broadcasts, ad-hoc activations and
  Nano-only surfaces (agent instances) have no engine check; a command
  without caller claims is treated as engine-internal rather than refused
  with `No authenticated user or client could be determined` (the gateway
  refuses unauthenticated requests first); deletion of a non-process
  resource checks `RESOURCE` `DELETE_RESOURCE` on `*`; and, with no tenancy
  model for process execution, no command carries a tenant check yet.
- **Read filtering: sequence flows after a migration (#2704).** Searches and
  gets return only what the caller may read, as Camunda's search client does
  (see *Read filtering of searches and gets* in
  `docs/security/authorizations.md`). Each taken sequence flow is authorized
  by the process it was taken under, as Camunda filters on the flow row's own
  process id. Like Camunda, a migration re-stamps the flows still waiting
  at a parallel or inclusive gateway with the target process, so after a
  migration from `A` to `B` a reader of `B` sees them and a reader of `A`
  only does not (https://github.com/nanobpm/nano-bpm/issues/4207). Nano
  keeps the source flow id on a re-stamped flow. Unlike Camunda, Nano
  re-stamps a waiting flow only when the read model knows exactly which
  tokens of its join still wait: see the limit in *Read filtering of searches
  and gets* in `docs/security/authorizations.md`. Any other waiting flow stays
  readable under its previous process. A flow whose origin is
  unknown (taken before read-model schema 52, or replayed from a journal tail
  that cannot name its process) is shown only to a caller who may read every
  process.

### The command caller — a lead record, not a record-envelope field

Camunda carries the caller's claims (`authorized_username`,
`authorized_client_id`, `authorized_tenants`, `authorized_anonymous_user`,
`user_token_claims`, `user_groups_claims`) on every command record's
`authorization` envelope. Nano records the same claims map (`CallerClaims`,
`engine-core/src/caller.rs`, #2700, [ADR 0071](adr/0071-engine-identity-authorization-parity.md))
with these differences:

- **Shape.** The claims are recorded once per command, as its lead
  `CallerAttributed` record (the command kind, the claims and `records`, the
  number of the command's records that immediately follow), ahead of the
  records the command produced, not on every follow-up record. An audit
  consumer attributes exactly the next `records` records to the caller, so an
  unattributed command later in the same Raft batch is never misattributed. Engine- and cluster-generated work (timers, job timeouts, routing,
  distribution) has no lead record: it is internal, as in Camunda.
- **Identity values.** The value is the engine identity id: the bare
  username for a basic user (`alice`), the provider-qualified id otherwise
  (`oidc:<issuer>:<sub>`, `static:ci`). A `loopback`
  or `none`-provider (`anonymous`) caller is recorded as the client id
  `loopback` / `anonymous`. Today Nano never sets `authorized_anonymous_user`
  (in Camunda it bypasses authorization); this changes when
  [ADR 0071](adr/0071-engine-identity-authorization-parity.md) lands (see the
  planned deviations below).
- **Token claims are allow-listed.** `user_token_claims` records only the
  verified OIDC claims named in `[security.caller-claims] token-claims`
  (default: none), each as its JSON text. The claims reach the replicated log,
  snapshots and every export, so nothing is persisted unless configured.
  `user_groups_claims` is the OIDC groups claim only.
- **Tenants.** `authorized_tenants` is not a gateway claim: as in Camunda, the
  engine resolves the caller's tenants from engine state when tenant checks
  land, never from the principal. It is recorded empty today.
- **No behaviour change.** Recording the caller changes no status code, error
  body or authorization decision. With authorizations disabled (the zero-config
  default) the only difference is the extra lead record.
- **One identity claim.** Exactly one of `authorized_username` /
  `authorized_client_id` is set, matching the admitted principal's kind.
  Camunda can set both on one command; Nano admits a request as exactly one
  principal.
- **Compatibility.** Journals, snapshots, Raft entries and peer frames written
  before #2700 decode with no caller; the new Raft envelope field and the
  peer-frame `caller` member are additive and ignored by older nodes. A
  client-supplied `caller` member on a Falcon frame is ignored: only the
  authenticated cluster channel carries a forwarded caller.

### The user-operations audit log (#2705)

Nano projects Camunda 8.9's user-operations audit log
(`read-model/src/audit_log.rs`, `read-model/src/store/audit.rs`) from the
`CallerAttributed` lead record each caller-carrying command journals (#2700).
An entry follows `AuditLogResult`: `actorId`/`actorType` come from the caller
(`USER`, `CLIENT`, `ANONYMOUS` or `UNKNOWN`), and `operationType`,
`entityType`, `entityKey`, `category` and the related keys come from the
command and the records it produced. A command the engine **rejects** is
recorded as a `FAIL` entry. Where Nano differs:

- **Only caller-carrying commands are audited.** Commands without a caller
  (engine- and cluster-generated work, and requests that reach no security
  gate) produce no entry. Auditing follows the caller, not the authorization
  setting: with authorizations disabled, a request the security gate still
  admits as a principal (for example the default loopback identity) is
  attributed to it and audited.
- **Timestamps are projection time.** The journal carries no per-command
  timestamp, so a `SUCCESS` entry is dated when the read model projects it,
  like the read model's other dates; a delayed export or a rebuild from the
  journal dates historical entries at that time. `FAIL` entries are dated
  when the engine rejects the command.
- **Audited operations.** Process-instance create, cancel, modify, migrate,
  suspend, resume and history delete; variable updates; incident resolve; job
  updates; user-task assign, unassign, update and complete; decision evaluate
  and decision-instance delete; deployments and resource delete. Identity
  administration (users, groups, roles, tenants, authorizations, mapping rules)
  and batch operations are not served by Nano, so the `ADMIN` category and the
  `batchOperation*`, `formKey`, `agentElementId`, `relatedEntity*` and
  `inboundChannel*` fields are always null. Filters on them match only
  `$exists: false`.
- **Rejections and failures.** Camunda audits only some rejections (for
  example a cancel or a migration refused as `INVALID_STATE`); Nano records a
  `FAIL` entry for every audited command it refuses with a caller (ADR 0071,
  required test 3), including a deployment the gateway refuses before any
  engine sees it (a resource that does not parse, an empty or malformed
  multipart body, a deployment too large to replicate). A deployment shed as
  transiently unavailable (a saturated deploy queue, no partition leader) is
  not a refused command and is not audited. A failed standalone decision
  evaluation is `EVALUATE` / `DECISION` / `FAIL`, as Camunda's
  `DecisionEvaluation:FAILED`; Camunda writes the event's rejection type
  (`NULL_VAL`) into `entityDescription`, Nano leaves it null.
- **Process definition metadata.** A process deployment entry carries
  `processDefinitionKey` and `processDefinitionId`, as Camunda's. Every
  instance-scoped entry (cancel, suspension, variables, incidents, jobs,
  user tasks; `SUCCESS` or `FAIL`) takes them from its process instance, so
  the definition filters of `searchAuditLogs` find it. One deployment is one
  entry in Nano (Camunda writes one per deployed resource), naming its first
  process.
- **Retention.** Entries of a process instance are deleted with that
  instance's history (history retention and explicit deletion). A shard also
  keeps only the entries of about the last `AUDIT_LOG_MAX_ROWS` (100 000)
  journaled commands and, counted separately, of the last 100 000 rejected
  ones; that bounds the entries that have no process instance, such as
  deployments.
- **Keys and scope.** A `SUCCESS` entry's key is its lead record's journal
  position, composed with the partition id like every Nano key. A `FAIL` entry
  is keyed in a separate range at or above `2^50` within its partition. It is
  recorded only in the read model of the node that rejected the command and is
  not journaled, so a read-model rebuild from the journal does not restore it.
- **Tenant.** `tenantId` is always `<default>`.
- **Permission.** `searchAuditLogs` and `getAuditLog` need `AUDIT_LOG:READ`.
  `searchUserTaskAuditLogs` follows the spec's `x-required-permissions`
  (`USER_TASK:READ` or `PROCESS_DEFINITION:READ_USER_TASK`), as Camunda does.
- **No secrets.** An entry stores the caller's id, never a token, password or
  variable value.

### Identity REST deviations (#2702)

The identity endpoints answer in Camunda's shapes, with these differences:

- **Authorizations are not enforced by these endpoints yet** (ADR 0071's
  engine-side slice). As in Camunda with authorizations disabled,
  `GET /v2/authentication/me` reports `authorizedComponents: ["*"]` and
  `POST /v2/authentication/me/authorizations/search` reports
  `authorizationsEnabled: false`. Behaviour of every other endpoint is
  unchanged whether or not `[security.authorizations]` is enabled.
- **`canLogout` is `true` only for a console login session** (#2706,
  [security/console-login.md](security/console-login.md)), as for a Camunda
  webapp session; a request with per-request credentials (token, Basic header)
  has nothing to log out and reports `false`. `salesPlanType` is `null` and
  `c8Links` is empty.
- **The caller is anonymous** (`isAnonymous: true`, `username: null`) when no
  security provider is configured or the request is admitted as the
  `anonymous` principal. Otherwise `username` is the provider-qualified id
  (`static:ci`, `oidc:corp:alice`, …), except that a `basic` user is its bare
  username (`alice`), as in Camunda: a user created over REST as `alice` is
  the Basic caller `alice`, and memberships and authorizations of a `basic`
  principal key on the bare username. Groups, roles and tenants are resolved
  transitively from the engine memberships, the token's groups claim and the
  mapping rules whose claim the token carries.
- **Spec-only deviation: undeclared identity rejection statuses.** Camunda
  answers every rejection with its `GatewayErrorMapper` status at runtime
  (`NOT_FOUND` 404, `INVALID_ARGUMENT` 400, `ALREADY_EXISTS` /
  `INVALID_STATE` 409, `FORBIDDEN` 403), but its published spec omits some
  of them on identity writes (for example 409 on `createAuthorization`,
  `updateRole`, the `assign*ToTenant` and `unassign*` operations, 404 on
  the `create*` operations, 403 on `deleteUser`). Nano declares them
  (`spec-patches/patches.yaml`) and answers them, never 500, as Camunda
  does; `identity_rejections_answer_camunda_status` guards every identity
  write against every kind (#2832), and every identity read against the
  kinds it can return (#4362). The reads that needed it are the five
  `search*ForTenant` member searches, which upstream declares with only a
  200 (Nano adds 400, 401, 403, 404 and 500, as on the group and role
  member searches), and `getAuthorization`, which lacks the 400 of a
  malformed key.
- **Users are not required to exist** (`local_users_enabled` is false, see
  *Identity entities are engine state*): memberships and authorization owners
  may name identity-provider users. A user created through `POST /v2/users`
  is stored with an argon2id hash of its password; the in-browser engine
  (`handle()`) discards the password (empty hash), since nothing
  authenticates there.
- **The in-browser engine serves a subset**: users, groups, roles, tenants,
  mapping rules and authorizations CRUD and search, and the group, role and
  tenant memberships the REST conformance suite drives
  (`engine-wasm/src/gateway.rs` `IdentityOp`); the rest are unrouted there
  (`404`, or `405` where the path serves another method).

### Console login deviations (#2706)

Camunda's web apps sign people in with Spring Security: a login form for
Basic users, or the OIDC authorization-code flow, then a server-side web
session. Nano's console does the same ([security/console-login.md](security/console-login.md)),
and the session carries the user's principal to every request, as in
Camunda. The differences:

- **Routes and cookie names are Nano's**: `/console/auth/login`,
  `/console/auth/oidc/callback` and `/console/auth/logout`, and the cookie
  `__Host-nano_session`, not Camunda's `/login`, `/sso-callback`, `/logout`
  and session cookie.
- **Sessions are in memory.** Camunda can persist web sessions in secondary
  storage; a Nano gateway restart signs everyone out.
- **An OIDC session ends when its ID token expires** (and at the latest after
  `[security.console] session-ttl-secs`). Nano does not refresh the token.
- **Logout is local.** Nano ends its own session; it does not redirect to the
  IdP's end-session endpoint.
- With authorizations disabled, behaviour is unchanged: a signed-in user is
  admitted as any authenticated caller is.

### Identity and authorization deviations (ADR 0071)

Planned behaviour of engine-level authorization
([ADR 0071](adr/0071-engine-identity-authorization-parity.md)) that differs from
Camunda 8.8/8.9:

- **Provider-qualified ids.** OIDC and static principals are
  `oidc:<issuer>:<id>` / `static:ci`, not bare client ids. A basic user is its
  bare username (`alice`) in engine identity, audit and `/me`; TOML grants and
  `admins` still name it `basic:alice` and are mapped on migration.
- **One identity claim per command** (see above). Internal only: clients cannot
  observe it. (`none`-provider callers will get `authorized_anonymous_user` and
  skip the check, as in Camunda; startup is refused when `none` is combined
  with authorizations enabled unless `allow-unprotected-anonymous = true`, and
  always while any grant names owner `anonymous`.)
- **Tenant rejection types follow Camunda per command** (not a deviation, noted
  for clients): `NOT_FOUND` where a lookup hides another tenant's record (user
  tasks), `FORBIDDEN` for creation (deployment create), `403` for search
  get-by-key.
- **Identity changes are eventually visible across partitions**, as in Camunda;
  a command racing a revocation on another partition may pass once. The owner
  has accepted this window.
- **Default roles are seeded only with `[security.initialization]`.** Camunda
  8.10 always seeds its default roles and their authorizations (admin,
  readonly-admin, connectors, app-integrations, rpa, task-worker) on a fresh
  cluster, so `POST /v2/authorizations/search` returns items with an empty
  filter. Nano creates the same roles and grants
  (`engine-core/src/identity/permissions.rs::default_roles`) only through the
  one-shot `Initialize` command, which the server submits only when
  `[security.initialization]` is enabled (ADR 0071 §5, "Default roles at
  bootstrap"). The default configuration is single-user with unlimited
  access, so on it `searchAuthorizations` returns no items. This is a
  deliberate divergence
  ([#3227](https://github.com/nanobpm/nano-bpm/issues/3227)); enable
  `[security.initialization]` to get Camunda's seeded roles.

## 6. What is deliberately absent

Nano is a **headless engine plus a RAD IDE**, not a re-implementation of the whole
Camunda 8 platform. The following are intentionally not present:

- **Operate, Tasklist, Optimize.** There is no drop-in equivalent. Nano's position
  ([ADR 0022](adr/0022-nano-rad-application.md)) is that the *binding* — an App that
  ties triggers, processes, decisions, forms, and data into one artifact — is the
  product, in place of "build a bespoke frontend, or run Operate + Tasklist." The web
  console provides model authoring, an explorer, traces, and a worker view for
  development, not a production Operate/Tasklist substitute.
- **Elasticsearch / an exporter data lake.** Nano keeps a built-in read model; there
  is no Elasticsearch dependency and no Camunda exporter protocol.
- **Authorization enforcement, multi-tenancy.** The C8 identity-management
  endpoints are served (§4); the engine enforces grants per command once the
  replicated enforcement policy is on (ADR 0071, #2828). There is no tenancy
  model for process execution or isolation; tenancy exists only as a scope for
  cluster variables (§4). Treat Nano as single-tenant.
- **Zeebe gRPC.** Nano serves the **v2 REST** API (and a Falcon WebSocket command
  stream), not the legacy Zeebe gRPC gateway protocol.

---

## 7. Identity and authorization (differential against a real Camunda)

The identity-parity plan ([ADR 0071](adr/0071-engine-identity-authorization-parity.md)) is checked by a differential harness, [`formal/parity/identity/`](../formal/parity/identity/README.md) (https://github.com/nanobpm/nano-bpm/issues/2707). It plays the same identity and authorization scenarios (built-in roles, direct/group/role/mapping-rule grants, the `*` wildcard, process-instance creation, job operations, user-task grants by property, search filtering, `/v2/authentication/me`, identity CRUD validation errors and audit-log entries) against Nano and a live Camunda 8.9+, and compares status codes and normalised response bodies. Scenarios whose Nano side has not landed are marked *pending* (run against Camunda only) and are turned on as their issues land. It runs on a schedule (`.github/workflows/parity-identity-daily.yml`), not as a PR gate.

### Camunda security defaults (camunda-security-library)

Camunda reads these `camunda.security.*` defaults from `camunda-security-library`; they are not in its REST spec, so Nano has to match them deliberately. The values below come from [`formal/parity/identity/camunda-security-defaults.json`](../formal/parity/identity/camunda-security-defaults.json) (the source; a test keeps this table in sync). The scheduled job's `observe-defaults.mjs` step checks each one against the running Camunda's `/actuator/configprops` and fails on drift. The *Observed on* column names the Camunda image a value was last confirmed on.

| Key | Default | Observed on | Meaning |
|---|---|---|---|
| `camunda.security.authentication.oidc.usernameClaim` | `"sub"` | library source; not yet observed live | claim read as the user id |
| `camunda.security.authentication.oidc.clientIdClaim` | `null` | library source; not yet observed live | no client-id claim unless configured; machine callers need it set |
| `camunda.security.authentication.oidc.groupsClaim` | `null` | library source; not yet observed live | groups come from Camunda's own groups unless a claim is configured |
| `camunda.security.authentication.oidc.preferUsernameClaim` | `false` | library source; not yet observed live | when both claims are present, the client id wins |
| `camunda.security.authentication.oidc.scope` | `["openid","profile"]` | library source; not yet observed live | scopes requested at login |
| `camunda.security.authentication.oidc.grantType` | `"authorization_code"` | library source; not yet observed live | webapp login flow |
| `camunda.security.authentication.oidc.clientAuthenticationMethod` | `"client_secret_basic"` | library source; not yet observed live | token-endpoint client auth |
| `camunda.security.multiTenancy.checksEnabled` | `false` | library source; not yet observed live | tenant checks off by default |
| `camunda.security.multiTenancy.apiEnabled` | `true` | library source; not yet observed live | tenant endpoints available |

Nano's matching OIDC settings are `username-claim`, `client-id-claim`, `groups-claim` and `prefer-username-claim` in `[[security.oidc]]` ([security/oidc.md](security/oidc.md)).

## How to read a gap

Where a gap has an issue or ADR, it is linked above. If you hit an element that
deploys but does not behave — that is almost certainly a **parsed-not-executed** row
in §1, and the honest fix is to model around it (e.g. a message **catch** event or a
service-task worker in place of a message **throw**). If you hit a `501`, the
operation is genuinely unwired, not misconfigured.

Found drift between this audit and reality, or between it and `README.md` /
`USERGUIDE.md`? That is exactly the kind of staleness [#388](https://github.com/nanobpm/nano-bpm/issues/388)
tracks — please file it.
