//! A minimal BPMN 2.0 XML parser.
//!
//! This turns the slice of BPMN that the engine understands into
//! [`ProcessDefinition`]s, so processes can be deployed from `.bpmn` files
//! (e.g. exported by the Camunda Modeler) instead of only being built
//! programmatically with [`crate::ProcessBuilder`].
//!
//! It is deliberately tiny and dependency-free: a hand-rolled, namespace-prefix
//! agnostic XML scanner plus a single pass that recognises the supported flow
//! nodes. It is **not** a conformant BPMN/XML implementation — it understands
//! exactly the constructs the engine can execute and ignores the rest
//! (diagram interchange, documentation, lanes, …).
//!
//! ## Supported subset
//!
//! * `process` (one or more per file) with its `id`.
//! * Flow nodes: `startEvent`, `endEvent` (plain none end; with a nested
//!   `terminateEventDefinition` — a terminate end that kills the remaining
//!   tokens in its enclosing scope; or with a nested `errorEventDefinition`
//!   `errorRef` — an **error end event** that throws the referenced error code
//!   on completion, caught exactly like a job-thrown error by a matching error
//!   boundary or error event sub-process, else an `UNHANDLED_ERROR` incident,
//!   #1592), `task`/`manualTask` (abstract
//!   pass-through), `serviceTask`, `sendTask` (a job-based service task — its
//!   throwing cousin of `receiveTask`; a message `intermediateThrowEvent` /
//!   `endEvent` carrying a `zeebe:taskDefinition` is the same job worker),
//!   `userTask`, `exclusiveGateway`,
//!   `parallelGateway`, `inclusiveGateway`, `eventBasedGateway`.
//! * `subProcess` (embedded): its nested flow nodes/flows are scoped to it, and
//!   a `boundaryEvent` with an `errorEventDefinition` attached to it becomes an
//!   interrupting error boundary on the sub-process.
//! * `subProcess triggeredByEvent="true"` (an **event sub-process**, #1555): a
//!   container never entered by token flow, activated when its single typed
//!   start event's trigger fires while the enclosing scope (the process, or an
//!   embedded sub-process) is active. The start event must carry exactly one of
//!   `messageEventDefinition`, `timerEventDefinition`, `signalEventDefinition`,
//!   `errorEventDefinition`, `escalationEventDefinition` or
//!   `conditionalEventDefinition`; `isInterrupting="false"` marks it
//!   non-interrupting (the default is interrupting; an error start is always
//!   interrupting). It is modelled as
//!   [`ElementKind::EventSubProcess`](crate::model::ElementKind::EventSubProcess)
//!   carrying its trigger; the engine arms the trigger while the enclosing
//!   scope is active (see the engine-core README for the runtime semantics).
//! * A process-level `startEvent` with a nested `conditionalEventDefinition`/
//!   `condition` (a **root-level conditional start event**, #932): modelled as
//!   [`ElementKind::ConditionalStartEvent`](crate::model::ElementKind::ConditionalStartEvent).
//!   It opens no subscription; a conditional evaluation
//!   (`Command::EvaluateConditionalStartEvents`, `POST /v2/conditionals/evaluation`)
//!   creates an instance for each such start whose condition holds.
//! * `intermediateCatchEvent` with a nested `timerEventDefinition`/`timeDuration`
//!   (timer catch) or a nested `messageEventDefinition` (message catch).
//! * Link events: an `intermediateThrowEvent` with a `linkEventDefinition name`
//!   (a link *throw*) and an `intermediateCatchEvent` with a matching
//!   `linkEventDefinition name` (a link *catch*). The throw has no outgoing flow
//!   and the catch no incoming flow; on completion the throw hands its token to
//!   the matching catch in the same scope, which then routes onward — the
//!   standard "page-break connector" idiom. Reference integrity (every throw has
//!   a matching, unique catch) is enforced at deploy
//!   (Zeebe `ModelUtil.verifyLinkIntermediateEvents`).
//! * `boundaryEvent` with `attachedToRef` and a nested `errorEventDefinition`
//!   `errorRef`, resolved against definitions-level `error` elements
//!   (`<error id="…" errorCode="…">`) into an error boundary event; or a nested
//!   `timerEventDefinition` (timer boundary); or a nested `messageEventDefinition`
//!   (message boundary); or a nested `compensateEventDefinition` (compensation
//!   boundary — see below). `cancelActivity="false"` makes a timer or message
//!   boundary **non-interrupting** (the activity keeps running and a parallel
//!   token is spawned on each fire); the default is interrupting.
//! * Compensation: a `boundaryEvent` with a `compensateEventDefinition`, wired
//!   via an `<association sourceRef targetRef>` to an `isForCompensation` handler
//!   activity, marks its attached activity compensable. A
//!   `compensateEventDefinition` on an `intermediateThrowEvent`/`endEvent`
//!   triggers compensation: the completed compensable activities in scope have
//!   their handlers run (reverse completion order), and the throw event rests
//!   until they finish before routing onward (single-activity path).
//! * Escalation (#1173): an `escalationEventDefinition` on an
//!   `intermediateThrowEvent`/`endEvent` raises the referenced escalation code;
//!   an `escalationEventDefinition` on a `boundaryEvent` (attached to an
//!   embedded sub-process) catches a matching code raised inside that
//!   activity's scope, propagating up the enclosing scopes (an exact code beats
//!   a catch-all with no `escalationRef`). `cancelActivity="false"` (the
//!   escalation default idiom) makes the boundary non-interrupting — the
//!   activity keeps running and a parallel token is spawned; interrupting tears
//!   the activity's scope down. An uncaught escalation is ignored (no incident),
//!   matching Zeebe. Escalation is non-critical, so the throw always continues.
//! * Definitions-level `message` elements (`<message id="…" name="…">`) with a
//!   nested `zeebe:subscription correlationKey="=var"`, referenced by message
//!   catch/boundary events via `messageRef`.
//! * `zeebe:properties` / nested `zeebe:property name="…" value="…"` on any flow
//!   node (#1499): generic vendor extension metadata, carried verbatim onto the
//!   element's [`Element::properties`](crate::model::Element::properties). This
//!   is the channel Camunda uses to mark a process as an MCP tool
//!   (`io.camunda.tool:name` / `:purpose` / `:input_N_*` on a message start
//!   event) or an inbound connector (`inbound.type`); the engine projects the
//!   tool markers onto the message start subscription (`toolName` /
//!   `toolProperties` on `searchMessageSubscriptions`).
//! * A service task's job type is taken from a nested
//!   `zeebe:taskDefinition type="…"`; if absent it defaults to the task id. A
//!   FEEL expression (`type="=jobType"`, `type='="worker-" + region'`) is
//!   evaluated against the instance variables at job-creation time via
//!   [`crate::feel`]; an expression that cannot be evaluated falls back to the
//!   literal text (no incident is raised).
//! * A user task's assignment/scheduling/priority attributes come from nested
//!   `zeebe:assignmentDefinition` (`assignee`, `candidateGroups`,
//!   `candidateUsers`), `zeebe:taskSchedule` (`dueDate`, `followUpDate`) and
//!   `zeebe:priorityDefinition` (`priority`). Each may be a literal or a FEEL
//!   expression resolved against the instance variables when the task is created.
//!   Its form linkage comes from nested `zeebe:formDefinition` (`formId` for an
//!   embedded/deployment form, resolved to a numeric form key at task creation
//!   under the default `latest` binding — a `deployment`/`versionTag`
//!   `bindingType` is rejected at deploy rather than silently degraded, #1190;
//!   `externalReference` for an external form).
//! * `sequenceFlow` with `sourceRef`/`targetRef`, and an optional
//!   `conditionExpression` whose FEEL body is stored verbatim and evaluated by
//!   [`crate::feel`] at a condition-routed gateway — exclusive (XOR) or
//!   inclusive (OR) (comparisons, arithmetic, boolean logic, member access — not
//!   just equality). A condition that fails to
//!   evaluate to a boolean raises an `ExpressionEvaluation` incident.
//! * A `serviceTask` bearing a `zeebe:agentDefinition agentType="aiAgentTask"`
//!   (or `"external"`) extension marker remains an ordinary
//!   [`ServiceTask`](crate::model::ElementKind::ServiceTask), with agent metadata.
//!   It creates a normal job; the worker explicitly registers its AgentInstance
//!   via `CreateAgentInstance`. Supplied job attribution is lease-validated,
//!   and history-bearing requests require it. Its job type comes from a co-located
//!   `zeebe:taskDefinition type` (literal or FEEL), or the element id when absent.
//!   Placement mirrors Camunda's
//!   `AgentDefinitionValidator`: `aiAgentTask` is only valid on a `serviceTask`
//!   and `aiAgentSubProcess` only on an `adHocSubProcess`; the wrong placement
//!   (or an unknown `agentType`) is rejected at parse time.
//! * `zeebe:executionListeners` / nested `zeebe:executionListener`
//!   (`eventType` `start`/`end`, ADR 0037): parsed on activities (including
//!   `receiveTask`, which rides the `io_stack` like the other plain tasks),
//!   sub-processes, ad-hoc/call containers, **gateways** (exclusive/parallel/
//!   inclusive/event-based), **start events**, and **boundary events** (#1197).
//!   Each
//!   listener attaches to its own element (activities/gateways/start & end events
//!   ride the `io_stack`; a boundary event carries its listeners on the buffered
//!   boundary and re-attaches them by id at build) and fires through the shared
//!   activation/completion listener gate. A listener that could never fire is
//!   rejected at deploy rather than dropped (`UnsupportedExecutionListener`):
//!   a multi-incoming parallel gateway (a *join* — both phases), the `start`
//!   listener of a multi-incoming inclusive gateway (its `end` listener IS
//!   supported), a compensation boundary event, a listener on a
//!   surplus signal start event (demoted to an inert throw), a **tool of an
//!   ad-hoc sub-process** (pruned leaf tools and directly-activated embedded
//!   tools both bypass the listener gate), and a sequence-flow ("take") listener
//!   (edges, not elements — deferred, #1198). A listener on the `<process>`
//!   itself is likewise rejected — the process element has no activation/
//!   completion lifecycle and is never ridden by a token. A `zeebe:taskListener`
//!   declared on
//!   a non-user-task element is likewise rejected (`UnsupportedTaskListener`),
//!   since task-listener jobs only run on the user-task path.

use std::collections::BTreeMap;

use crate::model::{ProcessBuilder, ProcessDefinition};
/// The BPMN parse-error type, owned by [`crate::validate::error`] (the
/// validation seam that raises it) and re-exported here so every downstream
/// `bpmn::ParseError` path keeps resolving (#1203).
pub use crate::validate::error::ParseError;
use crate::xml::{attr, local_name, tokenize, Token};

mod build;
mod walk;
/// Re-exported from [`walk`] so [`parse_bpmn`] and the parser tests keep
/// calling the streaming parse entry unqualified after the split (#1207).
pub(crate) use walk::parse_with_captures;

/// Whether a tag reaching the in-process catch-all is genuinely ignorable
/// non-flow noise (diagram interchange, documentation, extension-element
/// children Nano reads elsewhere, structural/data/collaboration BPMN, and the
/// event definitions Nano *does* model), as opposed to an unmodelled flow
/// element / event definition that must be recorded for the unsupported-element
/// validator (#853).
///
/// This is deliberately an *exclusion* list of noise: anything not listed here
/// is recorded as a candidate unmodelled element, and #853 decides — from the
/// canonical supported-element registry — which recorded candidates are
/// genuinely unsupported. Over-recording a rare non-flow tag is harmless (the
/// validator filters it); silently dropping a real flow element is the bug this
/// closes.
fn is_ignorable_tag(tag: &str) -> bool {
    matches!(
        tag,
        // Diagram interchange (BPMNDI / OMGDI / DC).
        "BPMNDiagram"
            | "BPMNPlane"
            | "BPMNShape"
            | "BPMNLabel"
            | "BPMNLabelStyle"
            | "BPMNEdge"
            | "DiagramElement"
            | "Bounds"
            | "waypoint"
            | "Label"
            | "Font"
            // Documentation / extension containers (their meaningful children are
            // matched explicitly above, or intentionally ignored).
            | "documentation"
            | "extensionElements"
            | "text"
            | "modelerTemplate"
            | "userTaskForm"
            // Event definitions Nano *does* model (timer via <timeDuration>,
            // message/signal/error/escalation/link via their refs, conditional
            // via <condition>) — not "unsupported", so never recorded.
            | "timerEventDefinition"
            | "messageEventDefinition"
            | "signalEventDefinition"
            | "errorEventDefinition"
            | "escalationEventDefinition"
            | "linkEventDefinition"
            | "conditionalEventDefinition"
            // `terminateEventDefinition` is handled by an explicit parse arm (it
            // marks its owning `<endEvent>` as a terminate end event); it never
            // reaches the fallback, so it is not listed here.
            // Nested value/config children of already-modelled constructs.
            | "condition"
            | "conditionExpression"
            | "timeDuration"
            | "timeCycle"
            | "timeDate"
            | "completionCondition"
            | "loopCardinality"
            | "activationCondition"
            | "transitionCondition"
            | "incoming"
            | "outgoing"
            // Structural / data / collaboration / resourcing elements that carry
            // no executable flow semantics for Nano.
            | "laneSet"
            | "lane"
            | "flowNodeRef"
            | "childLaneSet"
            | "dataObject"
            | "dataObjectReference"
            | "dataStore"
            | "dataStoreReference"
            | "property"
            | "dataInput"
            | "dataOutput"
            | "dataInputAssociation"
            | "dataOutputAssociation"
            | "inputSet"
            | "outputSet"
            | "ioSpecification"
            | "sourceRef"
            | "targetRef"
            | "association"
            | "group"
            | "textAnnotation"
            | "participant"
            | "collaboration"
            | "messageFlow"
            | "category"
            | "categoryValue"
            | "categoryValueRef"
            | "auditing"
            | "monitoring"
            | "relationship"
            | "resource"
            | "resourceRef"
            | "resourceAssignmentExpression"
            | "potentialOwner"
            | "humanPerformer"
            | "performer"
            | "rendering"
    )
}

/// Parses BPMN 2.0 XML into the executable [`ProcessDefinition`]s it contains.
///
/// Returns one definition per `<process>` element, in document order.
///
/// ```
/// use nanobpmn_engine_core::bpmn::parse_bpmn;
/// let xml = r#"
///   <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
///     <bpmn:process id="p">
///       <bpmn:startEvent id="s" />
///       <bpmn:endEvent id="e" />
///       <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="e" />
///     </bpmn:process>
///   </bpmn:definitions>"#;
/// let defs = parse_bpmn(xml).unwrap();
/// assert_eq!(defs.len(), 1);
/// assert_eq!(defs[0].id, "p");
/// assert_eq!(defs[0].start_event, "s");
/// ```
pub fn parse_bpmn(xml: &str) -> Result<Vec<ProcessDefinition>, ParseError> {
    let parsed = parse_with_captures(xml)?;
    if let (Some((_, def)), Some(element_id)) = (parsed.first(), over_deep_expression(xml)) {
        return Err(ParseError::InvalidProcess {
            process_id: def.id.clone(),
            reason: format!(
                "element '{element_id}' has a FEEL expression nested deeper than the \
                 maximum depth of {}",
                crate::feel::MAX_NESTING_DEPTH
            ),
        });
    }
    // A literal repeating zero-period `timeCycle` would re-fire in a tight
    // loop (#2301): refuse it at deploy, naming the element.
    for (_, def) in &parsed {
        for (element_id, element) in &def.elements {
            // Every place a timer definition lives: the element's own timer
            // and an event sub-process's timer trigger (#2301).
            let esp_timer = match &element.kind {
                crate::model::ElementKind::EventSubProcess {
                    trigger: crate::model::EventSubProcessTrigger::Timer(t),
                    ..
                } => Some(t),
                _ => None,
            };
            for timer in element.timer.iter().chain(esp_timer) {
                let crate::model::TimerDef {
                    kind: crate::model::TimerDefKind::Cycle,
                    expr,
                } = timer
                else {
                    continue;
                };
                if crate::engine::timer_cycle::TimerCycle::is_repeating_zero_period_literal(expr) {
                    return Err(ParseError::InvalidProcess {
                        process_id: def.id.clone(),
                        reason: format!(
                            "element '{element_id}' has the timeCycle '{expr}', a repeating \
                             zero-length interval; use a positive period"
                        ),
                    });
                }
            }
        }
    }
    parsed
        .into_iter()
        .map(|(capture, def)| {
            // Run the post-parse validators (deploy-validation parity, #850).
            crate::validate::run(&crate::validate::ValidationInput {
                def: &def,
                capture: &capture,
            })?;
            Ok(def)
        })
        .collect()
}

/// The deepest element nesting a BPMN document may have (#2377). Deeper
/// documents are rejected as malformed before any other scan.
pub(crate) const MAX_ELEMENT_DEPTH: usize = 512;

/// How a field's value is read at runtime, for the deploy-time depth check.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FeelField {
    /// Never evaluated as FEEL (names, ids, documentation, unknown text).
    Literal,
    /// FEEL only when it carries a leading `=` (extension-element
    /// allowlisted attributes, timer definitions).
    Marked,
    /// Always FEEL, the `=` marker optional (flow conditions, conditional
    /// event conditions, multi-instance completion conditions).
    Always,
}

/// The [`FeelField`] rule for the text body of an element with local name
/// `local`, given whether it sits inside `<extensionElements>`.
fn text_field_rule(local: &str, in_extension: bool) -> FeelField {
    match local {
        // BPMN condition elements; a vendor extension child that merely shares
        // the local name is not a read extension, so it falls to `Literal`.
        "conditionExpression" | "condition" | "completionCondition" if !in_extension => {
            FeelField::Always
        }
        // Timer definitions likewise: only the BPMN elements are timers.
        "timeDuration" | "timeDate" | "timeCycle" if !in_extension => FeelField::Marked,
        _ => FeelField::Literal,
    }
}

/// The [`FeelField`] rule for attribute `attr` of an element with local name
/// `local`, given whether it sits inside `<extensionElements>` (#2377).
fn attr_field_rule(local: &str, attr: &str, in_extension: bool) -> FeelField {
    match (local, attr) {
        // Static metadata copied verbatim: custom headers and properties.
        ("header" | "property", _) if in_extension => FeelField::Literal,
        // Mapping targets are literal variable paths (`resolve.rs`).
        ("input" | "output", "target") if in_extension => FeelField::Literal,
        // Result / element variable names are literal paths.
        (_, "resultVariable")
        | ("loopCharacteristics", "inputElement" | "outputCollection")
        | ("adHoc", "outputCollection")
            if in_extension =>
        {
            FeelField::Literal
        }
        // Always FEEL, `=` optional (`expression::evaluate_feel`).
        ("loopCharacteristics", "inputCollection" | "outputElement")
        | ("adHoc", "activeElementsCollection" | "outputElement")
        | ("script", "expression")
        | ("subscription", "correlationKey")
            if in_extension =>
        {
            FeelField::Always
        }
        // Evaluated when `=`-marked: the explicit allowlist of extension
        // attributes the walker hands to the expression evaluator. Every
        // other extension attribute (ids, form references, link names,
        // unknown vendor attributes) is literal or ignored (#2377).
        ("calledDecision", "decisionId")
        | ("calledElement", "processId")
        | ("taskDefinition", "type" | "retries")
        | ("assignmentDefinition", "assignee" | "candidateGroups" | "candidateUsers")
        | ("taskSchedule", "dueDate" | "followUpDate")
        | ("priorityDefinition", "priority")
        | ("input" | "output", "source")
        | ("executionListener" | "taskListener", "type" | "retries")
            if in_extension =>
        {
            FeelField::Marked
        }
        _ if in_extension => FeelField::Literal,
        // Evaluated when `=`-marked: call targets and message/signal names.
        ("callActivity", "calledElement") | ("message" | "signal", "name") => FeelField::Marked,
        _ => FeelField::Literal,
    }
}

/// The id of the innermost element carrying an expression-bearing field that
/// nests deeper than the FEEL parser's maximum depth, if any (#2301). Such an
/// expression could never evaluate, so deploy rejects it instead of parking
/// every instance on an incident.
///
/// Only fields the runtime evaluates are checked, each under its own marker
/// rule (#2377): allowlisted extension attributes and timer definitions when
/// `=`-marked, and flow / conditional / completion conditions always (they
/// are FEEL without a marker). Literal values — names, documentation — are
/// never evaluated and so never rejected.
fn over_deep_expression(xml: &str) -> Option<String> {
    let tokens = crate::xml::tokenize(xml).ok()?;
    // (element id, local name, text rule) of every open element. Each step is
    // O(1) amortised, so the scan is linear in the document even when it nests
    // deeply (#2377): container membership is a per-name open count, not a
    // walk up the stack, and text accumulates into ONE buffer.
    let mut open: Vec<(Option<String>, String, FeelField)> = Vec::new();
    let mut open_counts: std::collections::BTreeMap<String, usize> =
        std::collections::BTreeMap::new();
    let mut extension_depth: usize = 0;
    // Depth of an ignored, non-executable subtree (documentation, diagram
    // interchange): nothing inside it is evaluated, so nothing is checked.
    let mut ignored_depth: usize = 0;
    // The outermost open expression-bearing element (its index in `open`) and
    // its accumulated text. The walker appends every descendant text token to
    // the open expression, so the outermost buffer holds the concatenation of
    // the expression and everything nested in it (comment / CDATA splits and
    // nested children); nested expression elements are part of that text.
    let mut active: Option<(usize, String)> = None;
    // `tokenize` already decodes entities in attribute values and ordinary
    // text, and keeps CDATA verbatim, so the value is judged as-is: decoding
    // again would inspect a different expression than the runtime (#2377).
    let is_over_deep = |v: &str, rule: FeelField| {
        let feel = match rule {
            FeelField::Literal => false,
            FeelField::Marked => v.trim_start().starts_with('='),
            FeelField::Always => !v.trim().is_empty(),
        };
        feel && crate::feel::exceeds_max_nesting_depth(v)
    };
    let owner = |open: &[(Option<String>, String, FeelField)]| {
        open.iter().rev().find_map(|(id, ..)| id.clone())
    };
    let inside = |counts: &std::collections::BTreeMap<String, usize>, container: &str| {
        counts.get(container).is_some_and(|n| *n > 0)
    };
    for token in tokens {
        match token {
            crate::xml::Token::Start {
                name,
                attrs,
                self_closing,
            } => {
                let local = crate::xml::local_name(&name).to_string();
                let id = crate::xml::attr(&attrs, "id").map(str::to_string);
                let in_extension = extension_depth > 0;
                // Documentation and diagram interchange are never executed;
                // their subtree is skipped (#2377). Documentation nested in an
                // open expression is still part of that expression's text.
                let ignored = ignored_depth > 0
                    || (active.is_none()
                        && matches!(local.as_str(), "documentation" | "BPMNDiagram"));
                // The walker only captures these extension children inside
                // their container; a stray lookalike is ignored metadata, so
                // its attributes are literal (#2377).
                let required_containers: &[&str] = match local.as_str() {
                    "input" | "output" => &["ioMapping"],
                    "executionListener" => &["executionListeners"],
                    "taskListener" => &["taskListeners"],
                    "subscription" => &["message"],
                    // `zeebe:loopCharacteristics` is read only inside an
                    // activity's `multiInstanceLoopCharacteristics`.
                    "loopCharacteristics" => &["multiInstanceLoopCharacteristics"],
                    // `zeebe:adHoc` is retained only on an ad-hoc subprocess.
                    "adHoc" if in_extension => &["adHocSubProcess"],
                    // User-task scheduling and assignment are read only on a
                    // user task (`cur_user_task` in `walk.rs`).
                    "assignmentDefinition" | "taskSchedule" if in_extension => &["userTask"],
                    _ => &[],
                };
                let captured = !ignored
                    && (required_containers.is_empty()
                        || required_containers.iter().any(|c| inside(&open_counts, c)));
                // A `zeebe:script` is kept only when it carries BOTH
                // `expression` and `resultVariable` (`walk.rs`); otherwise the
                // task stays job-based and never evaluates the expression.
                let captured = captured
                    && !(local == "script"
                        && in_extension
                        && crate::xml::attr(&attrs, "resultVariable").is_none());
                if captured
                    && attrs.iter().any(|(k, v)| {
                        is_over_deep(
                            v,
                            attr_field_rule(&local, crate::xml::local_name(k), in_extension),
                        )
                    })
                {
                    return Some(id.or_else(|| owner(&open)).unwrap_or_default());
                }
                if !self_closing {
                    if local == "extensionElements" || extension_depth > 0 {
                        extension_depth += 1;
                    }
                    if ignored {
                        ignored_depth += 1;
                    }
                    // The walker captures these BPMN text fields only while
                    // their owning element is open (`walk.rs`); a lookalike
                    // elsewhere is ignored (#2377).
                    let text_containers: &[&str] = match local.as_str() {
                        "conditionExpression" => &["sequenceFlow"],
                        "condition" | "timeDuration" | "timeDate" => {
                            &["intermediateCatchEvent", "boundaryEvent", "startEvent"]
                        }
                        "timeCycle" => &["boundaryEvent", "startEvent"],
                        // Kept only on a multi-instance loop or an ad-hoc
                        // container (`walk.rs`); elsewhere it is ignored.
                        "completionCondition" => {
                            &["multiInstanceLoopCharacteristics", "adHocSubProcess"]
                        }
                        _ => &[],
                    };
                    let rule = if !ignored
                        && (text_containers.is_empty()
                            || text_containers.iter().any(|c| inside(&open_counts, c)))
                    {
                        text_field_rule(&local, in_extension)
                    } else {
                        FeelField::Literal
                    };
                    if rule != FeelField::Literal && active.is_none() {
                        active = Some((open.len(), String::new()));
                    }
                    *open_counts.entry(local.clone()).or_insert(0) += 1;
                    open.push((id, local, rule));
                }
            }
            crate::xml::Token::End { .. } => {
                let depth = open.len().saturating_sub(1);
                if let Some((at, text)) = &active {
                    if *at == depth {
                        if let Some((_, _, rule)) = open.last() {
                            if is_over_deep(text, *rule) {
                                return Some(owner(&open).unwrap_or_default());
                            }
                        }
                        active = None;
                    }
                }
                extension_depth = extension_depth.saturating_sub(1);
                ignored_depth = ignored_depth.saturating_sub(1);
                if let Some((_, local, _)) = open.pop() {
                    if let Some(n) = open_counts.get_mut(&local) {
                        *n = n.saturating_sub(1);
                    }
                }
            }
            crate::xml::Token::Text(text) => {
                if let Some((_, buf)) = active.as_mut() {
                    buf.push_str(&text);
                }
            }
        }
    }
    None
}

/// Returns a FEEL [`crate::model::TimerDef`] of `kind` when `trimmed` is a FEEL
/// expression (a leading `=`), otherwise `None` (the caller treats it as a
/// static ISO-8601 literal).
fn feel_timer_expr(
    trimmed: &str,
    kind: crate::model::TimerDefKind,
) -> Option<crate::model::TimerDef> {
    if trimmed.starts_with('=') {
        Some(crate::model::TimerDef {
            kind,
            expr: trimmed.to_string(),
        })
    } else {
        None
    }
}

/// Parses an ISO-8601 duration (e.g. `PT5S`, `PT1M30S`, `PT2H`, `P1DT6H`,
/// `P1W`) into milliseconds. Thin BPMN-timer wrapper over the canonical
/// [`crate::temporal`] leaf ([`crate::temporal::DurationForm::BPMN_TIMER`]):
/// weeks, days, hours, minutes and seconds are supported; the date-portion
/// years/months are ambiguous in length and not supported. Returns `None` if
/// the string is not a recognisable duration.
pub(crate) fn parse_iso8601_duration(raw: &str) -> Option<u64> {
    crate::temporal::parse_duration_millis(raw)
}

/// Parses an ISO-8601 repeating interval (a BPMN `timeCycle`, e.g. `R/PT1H` or
/// `R5/PT1H`) into the interval in milliseconds. Thin wrapper over the canonical
/// engine `timeCycle` grammar ([`crate::engine::timer_cycle::TimerCycle`]), so
/// the parser and the runtime can never disagree on a cycle (#1878). The `Rn` repetition count is not part of the
/// interval: the parser retains the literal as the element's `TimerDef`, and
/// the engine bounds the cycle to `n` fires at runtime (#1596). A bare duration without the
/// `R[n]/` prefix is also accepted. Returns `None` if the interval portion is
/// not a recognisable fixed-length interval (a cron or calendar `P1M`/`P1Y`
/// cycle has no fixed interval).
pub(crate) fn parse_iso8601_cycle(raw: &str) -> Option<u64> {
    crate::engine::timer_cycle::TimerCycle::parse(raw)
        .map(|c| c.interval_millis())
        .filter(|&ms| ms > 0)
}

/// Parses a `zeebe:subscription correlationKey` expression into the name of an
/// instance variable: strips the leading FEEL `=` marker and trims. Returns
/// `None` if the result is empty.
///
/// This marker-free form is the canonical model representation of every
/// `correlation_key`; emitters normalize through this same function (so a
/// caller-supplied `"= key"` serializes as exactly one `=` marker).
pub fn parse_correlation_key(raw: &str) -> Option<String> {
    let expr = raw.trim();
    let expr = expr.strip_prefix('=').unwrap_or(expr).trim();
    if expr.is_empty() {
        None
    } else {
        Some(expr.to_string())
    }
}

#[cfg(test)]
mod tests;
