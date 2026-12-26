//! Rule #2710 — no silently dropped BPMN attributes.
//!
//! The defect class: Nano's parser reads the attributes it models and ignores
//! every other one. An attribute Zeebe validates or executes but Nano ignores is
//! a silent parity failure — the model deploys and runs differently from what
//! its author asked for, with no error. (`waitForCompletion="false"` on a
//! compensation throw, which Zeebe rejects and Nano used to run as `true`, and
//! the unparsed `activityRef` are the two known instances.)
//!
//! The guard: every unprefixed (BPMN-namespace) attribute on a supported
//! element is judged against [`ATTRIBUTE_TABLE`], the **single source of
//! truth** for the attributes Nano knows. Each known attribute is either
//! [`Rule::Modelled`] (the parser reads it), [`Rule::NoEffect`] (it has no
//! effect on execution, in Nano or in Zeebe), or [`Rule::Value`] (only some
//! values are accepted; the rest are rejected with Zeebe's message). An
//! attribute the table does not list is rejected with
//! [`ParseError::UnsupportedAttribute`] — none is ignored. Teaching the parser a
//! new attribute means adding (or flipping) its row here.
//!
//! Out of scope, by construction:
//! * Prefixed attributes (`zeebe:modelerTemplate`, `xsi:type`, `xmlns:*`) and
//!   everything inside `<extensionElements>` — foreign-namespace vendor
//!   metadata; the parser never records them.
//! * Elements not in the table (`<process>`, `<definitions>`, artifacts such as
//!   `<association>`/`<textAnnotation>`, diagram interchange). Unmodelled flow
//!   elements are rejected wholesale by `unsupported_elements` (#853).

use super::{AttributeSite, ParseError, ValidationInput};

/// How Nano treats one known attribute.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Rule {
    /// The parser reads the attribute and the engine honours it.
    Modelled,
    /// The attribute has no effect on execution (in Zeebe either), so ignoring
    /// it cannot change behaviour.
    NoEffect,
    /// Only some values are valid; the check returns Zeebe's rejection message
    /// for an invalid one.
    Value(fn(&AttributeSite) -> Option<&'static str>),
    /// Nano honours the attribute only on some parent elements; the check
    /// returns `false` where it would be silently dropped, and the attribute is
    /// then rejected as [`ParseError::UnsupportedAttribute`] (a Nano-only
    /// divergence, not a Zeebe-invalid value).
    Placement(fn(&AttributeSite) -> bool),
}

/// A group of `(attribute, rule)` rows shared between elements.
type AttrGroup = &'static [(&'static str, Rule)];

/// Attributes every table element accepts.
const COMMON: &[(&str, Rule)] = &[("id", Rule::Modelled), ("name", Rule::NoEffect)];

/// `Activity` attributes (BPMN 2.0 §10.3.1). `startQuantity` /
/// `completionQuantity` are ignored by Zeebe as well.
const ACTIVITY: &[(&str, Rule)] = &[
    (
        "isForCompensation",
        Rule::Placement(is_for_compensation_placement),
    ),
    ("startQuantity", Rule::NoEffect),
    ("completionQuantity", Rule::NoEffect),
];

/// Attributes of tasks whose BPMN `implementation` / `operationRef` Zeebe
/// replaces with `zeebe:*` extension elements.
const IMPLEMENTED_TASK: &[(&str, Rule)] = &[
    ("implementation", Rule::NoEffect),
    ("operationRef", Rule::NoEffect),
];

/// `parallelMultiple` only matters with several event definitions, which Zeebe
/// and Nano both refuse (Nano rejects a multi-definition start, intermediate
/// catch and boundary event at build), so the flag itself has no effect.
const EVENT: &[(&str, Rule)] = &[("parallelMultiple", Rule::NoEffect)];

const GATEWAY: &[(&str, Rule)] = &[("gatewayDirection", Rule::NoEffect)];

/// `(element local name, attribute groups)`: the attributes known on each
/// supported element, besides [`COMMON`].
pub(crate) const ATTRIBUTE_TABLE: &[(&str, &[AttrGroup])] = &[
    // Events.
    (
        "startEvent",
        &[EVENT, &[("isInterrupting", Rule::Modelled)]],
    ),
    ("endEvent", &[]),
    ("intermediateCatchEvent", &[EVENT]),
    ("intermediateThrowEvent", &[]),
    (
        "boundaryEvent",
        &[
            EVENT,
            &[
                ("attachedToRef", Rule::Modelled),
                ("cancelActivity", Rule::Modelled),
            ],
        ],
    ),
    // Tasks and activities.
    ("task", &[ACTIVITY]),
    ("manualTask", &[ACTIVITY]),
    ("serviceTask", &[ACTIVITY, IMPLEMENTED_TASK]),
    ("businessRuleTask", &[ACTIVITY, IMPLEMENTED_TASK]),
    (
        "userTask",
        &[ACTIVITY, &[("implementation", Rule::NoEffect)]],
    ),
    (
        "scriptTask",
        &[ACTIVITY, &[("scriptFormat", Rule::NoEffect)]],
    ),
    (
        "sendTask",
        &[
            ACTIVITY,
            IMPLEMENTED_TASK,
            // Zeebe runs a send task as a job worker too and ignores its
            // `messageRef` (the worker publishes); Nano matches, so the
            // attribute cannot change behaviour.
            &[("messageRef", Rule::NoEffect)],
        ],
    ),
    (
        // A receive task with a `messageRef` waits for that message (#2751):
        // it opens a message subscription and completes on correlation.
        "receiveTask",
        &[
            ACTIVITY,
            IMPLEMENTED_TASK,
            &[("messageRef", Rule::Modelled)],
        ],
    ),
    (
        "callActivity",
        &[ACTIVITY, &[("calledElement", Rule::Modelled)]],
    ),
    (
        "subProcess",
        &[ACTIVITY, &[("triggeredByEvent", Rule::Modelled)]],
    ),
    (
        "adHocSubProcess",
        &[
            ACTIVITY,
            &[
                ("triggeredByEvent", Rule::NoEffect),
                ("cancelRemainingInstances", Rule::Modelled),
                ("ordering", Rule::NoEffect),
            ],
        ],
    ),
    (
        "multiInstanceLoopCharacteristics",
        &[&[
            ("isSequential", Rule::Modelled),
            ("cancelRemainingInstances", Rule::Modelled),
            ("behavior", Rule::NoEffect),
        ]],
    ),
    // Gateways.
    (
        "exclusiveGateway",
        &[GATEWAY, &[("default", Rule::Modelled)]],
    ),
    (
        "inclusiveGateway",
        &[GATEWAY, &[("default", Rule::Modelled)]],
    ),
    ("parallelGateway", &[GATEWAY]),
    ("eventBasedGateway", &[GATEWAY]),
    // Flows.
    (
        "sequenceFlow",
        &[&[
            ("sourceRef", Rule::Modelled),
            ("targetRef", Rule::Modelled),
            ("isImmediate", Rule::NoEffect),
        ]],
    ),
    // Event definitions.
    (
        "messageEventDefinition",
        &[&[
            ("messageRef", Rule::Modelled),
            ("operationRef", Rule::NoEffect),
        ]],
    ),
    ("timerEventDefinition", &[]),
    (
        "errorEventDefinition",
        &[&[("errorRef", Rule::Placement(error_ref_placement))]],
    ),
    (
        "signalEventDefinition",
        &[&[("signalRef", Rule::Placement(signal_ref_placement))]],
    ),
    (
        "escalationEventDefinition",
        &[&[("escalationRef", Rule::Modelled)]],
    ),
    ("conditionalEventDefinition", &[]),
    ("linkEventDefinition", &[]),
    // `activityRef` targets the compensation at one activity (#2709).
    (
        "compensateEventDefinition",
        &[&[
            ("waitForCompletion", Rule::Value(wait_for_completion)),
            ("activityRef", Rule::Modelled),
        ]],
    ),
    ("terminateEventDefinition", &[]),
    // Expression children the parser reads. Their BPMN `language` /
    // `evaluatesToTypeRef` are ignored by Zeebe too (every expression is FEEL
    // or a literal), so ignoring them cannot diverge.
    ("conditionExpression", &[EXPRESSION]),
    ("condition", &[EXPRESSION]),
    ("timeDuration", &[EXPRESSION]),
    ("timeCycle", &[EXPRESSION]),
    ("timeDate", &[EXPRESSION]),
    ("completionCondition", &[EXPRESSION]),
    ("loopCardinality", &[EXPRESSION]),
];

/// `tFormalExpression` attributes; see the table comment.
const EXPRESSION: &[(&str, Rule)] = &[
    ("language", Rule::NoEffect),
    ("evaluatesToTypeRef", Rule::NoEffect),
];

/// Child tags the parser reads whose attributes must be judged. A tag missing
/// from [`ATTRIBUTE_TABLE`] is exempt from the guard, so this list pins the
/// table's completeness (see `parser_read_children_are_in_the_table`).
#[cfg(test)]
pub(crate) const PARSER_READ_CHILDREN: &[&str] = &[
    "conditionExpression",
    "condition",
    "timeDuration",
    "timeCycle",
    "timeDate",
    "completionCondition",
    "loopCardinality",
    "multiInstanceLoopCharacteristics",
    "messageEventDefinition",
    "timerEventDefinition",
    "errorEventDefinition",
    "signalEventDefinition",
    "escalationEventDefinition",
    "conditionalEventDefinition",
    "linkEventDefinition",
    "compensateEventDefinition",
    "terminateEventDefinition",
];

/// Nano executes signal catch, boundary and start events only; a signal throw
/// or end event is built as a plain event that broadcasts nothing, so its
/// `signalRef` would be silently dropped.
fn signal_ref_placement(site: &AttributeSite) -> bool {
    !matches!(&*site.parent_tag, "intermediateThrowEvent" | "endEvent")
}

/// `isForCompensation="true"` makes an activity a compensation handler, but a
/// `receiveTask` is parsed as an inert pass-through that the handler
/// resolution does not recognise, so the flag would be silently dropped and the
/// task would run in ordinary token flow. Reject it there until receive tasks
/// are modelled; `"false"` (the default) is harmless everywhere. The value is
/// read as Zeebe reads it (case-insensitive), the same as the builder does.
fn is_for_compensation_placement(site: &AttributeSite) -> bool {
    &*site.tag != "receiveTask" || !crate::xml::is_true(&site.value)
}

/// Nano throws errors from end events and catches them on boundary and
/// (event-subprocess) start events; an error intermediate throw event is built
/// as a plain pass-through, so its `errorRef` would be silently dropped.
fn error_ref_placement(site: &AttributeSite) -> bool {
    &*site.parent_tag != "intermediateThrowEvent"
}

/// Zeebe parses `waitForCompletion` with `Boolean.parseBoolean` and rejects
/// anything but `true` on a compensation throw or end event
/// (`IntermediateThrowEventValidator`, `EndEventValidator`). On a compensation
/// boundary event the attribute is meaningless and Zeebe does not check it.
fn wait_for_completion(site: &AttributeSite) -> Option<&'static str> {
    if site.value.eq_ignore_ascii_case("true") {
        return None;
    }
    match &*site.parent_tag {
        "intermediateThrowEvent" => Some(
            "A compensation intermediate throwing event waitForCompletion attribute must be true or not present",
        ),
        "endEvent" => {
            Some("A compensation end event waitForCompletion attribute must be true or not present")
        }
        _ => None,
    }
}

/// The rule for `attribute` on `tag`: `None` when the tag is not judged,
/// `Some(None)` when the tag is judged but the attribute is unknown.
pub(crate) fn rule_for(tag: &str, attribute: &str) -> Option<Option<Rule>> {
    let (_, groups) = ATTRIBUTE_TABLE.iter().find(|(t, _)| *t == tag)?;
    let known = std::iter::once(COMMON)
        .chain(groups.iter().copied())
        .flat_map(|group| group.iter())
        .find(|(name, _)| *name == attribute)
        .map(|(_, rule)| *rule);
    Some(known)
}

/// Rejects the first recorded attribute that is unknown or carries an invalid
/// value.
pub(crate) fn validate(input: &ValidationInput<'_>) -> Result<(), ParseError> {
    let process_id = &input.capture.process_id;
    for site in &input.capture.attributes {
        match rule_for(&site.tag, &site.attribute) {
            None | Some(Some(Rule::Modelled | Rule::NoEffect)) => {}
            Some(Some(Rule::Value(check))) => {
                if let Some(reason) = check(site) {
                    return Err(ParseError::InvalidAttributeValue {
                        process_id: process_id.clone(),
                        element_id: site.element_id.to_string(),
                        attribute: site.attribute.clone(),
                        value: site.value.clone(),
                        reason,
                    });
                }
            }
            Some(Some(Rule::Placement(supported))) if supported(site) => {}
            Some(None | Some(Rule::Placement(_))) => {
                return Err(ParseError::UnsupportedAttribute {
                    process_id: process_id.clone(),
                    element_id: site.element_id.to_string(),
                    tag: site.tag.to_string(),
                    attribute: site.attribute.clone(),
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{rule_for, ATTRIBUTE_TABLE};
    use crate::bpmn::{parse_bpmn, ParseError};

    fn compensation_throw(tag: &str, def_attrs: &str) -> String {
        let (open, close) = (
            format!("<bpmn:{tag} id=\"throw\">"),
            format!("</bpmn:{tag}>"),
        );
        let (out, tail) = if tag == "endEvent" {
            ("", String::new())
        } else {
            (
                "<bpmn:outgoing>f2</bpmn:outgoing>",
                r#"<bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
                   <bpmn:sequenceFlow id="f2" sourceRef="throw" targetRef="e" />"#
                    .to_string(),
            )
        };
        format!(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
                 <bpmn:process id="p" isExecutable="true">
                   <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
                   {open}<bpmn:incoming>f1</bpmn:incoming>{out}
                     <bpmn:compensateEventDefinition {def_attrs} />
                   {close}
                   <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="throw" />
                   {tail}
                 </bpmn:process>
               </bpmn:definitions>"#
        )
    }

    // zeebe-cells: validation:IntermediateThrowEventValidator:a-compensation-intermediate-throwing-event-waitforcompletion-attribute-must-be-true-or-not-present validation:EndEventValidator:a-compensation-end-event-waitforcompletion-attribute-must-be-true-or-not-present
    #[test]
    fn wait_for_completion_false_is_rejected_on_compensation_throw_and_end_events() {
        for (tag, message) in [
            (
                "intermediateThrowEvent",
                "A compensation intermediate throwing event waitForCompletion attribute must be true or not present",
            ),
            (
                "endEvent",
                "A compensation end event waitForCompletion attribute must be true or not present",
            ),
        ] {
            for value in ["false", "no", ""] {
                let xml = compensation_throw(tag, &format!("waitForCompletion=\"{value}\""));
                match parse_bpmn(&xml) {
                    Err(ParseError::InvalidAttributeValue {
                        element_id,
                        attribute,
                        reason,
                        ..
                    }) => {
                        assert_eq!(element_id, "throw");
                        assert_eq!(attribute, "waitForCompletion");
                        assert_eq!(reason, message);
                    }
                    other => panic!("{tag} waitForCompletion={value:?}: got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn wait_for_completion_true_or_absent_is_accepted() {
        for tag in ["intermediateThrowEvent", "endEvent"] {
            for attrs in [
                "",
                "waitForCompletion=\"true\"",
                "waitForCompletion=\"TRUE\"",
            ] {
                let xml = compensation_throw(tag, attrs);
                assert!(
                    parse_bpmn(&xml).is_ok(),
                    "{tag} {attrs}: {:?}",
                    parse_bpmn(&xml).err()
                );
            }
        }
    }

    #[test]
    fn an_unlisted_attribute_on_a_supported_element_is_rejected() {
        // An invented attribute on an event definition names its owner.
        let xml = compensation_throw("intermediateThrowEvent", "bogus=\"task\"");
        assert!(
            matches!(
                parse_bpmn(&xml),
                Err(ParseError::UnsupportedAttribute { ref attribute, ref tag, ref element_id, .. })
                    if attribute == "bogus" && tag == "compensateEventDefinition" && element_id == "throw"
            ),
            "{:?}",
            parse_bpmn(&xml)
        );
        // An invented attribute on a task names the task.
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
             <bpmn:process id="p" isExecutable="true">
               <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
               <bpmn:task id="t" loopy="yes"><bpmn:incoming>f1</bpmn:incoming></bpmn:task>
               <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
             </bpmn:process>
           </bpmn:definitions>"#;
        assert!(
            matches!(
                parse_bpmn(xml),
                Err(ParseError::UnsupportedAttribute { ref attribute, ref element_id, .. })
                    if attribute == "loopy" && element_id == "t"
            ),
            "{:?}",
            parse_bpmn(xml)
        );
    }

    #[test]
    fn prefixed_attributes_and_extension_children_are_not_judged() {
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                       xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"
                       xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
             <bpmn:process id="p" isExecutable="true">
               <bpmn:startEvent id="s" zeebe:modelerTemplate="x"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
               <bpmn:serviceTask id="t" xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL">
                 <bpmn:extensionElements><zeebe:taskDefinition type="w" whatever="1" /></bpmn:extensionElements>
                 <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
               </bpmn:serviceTask>
               <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
               <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t">
                 <bpmn:conditionExpression xsi:type="bpmn:tFormalExpression">=true</bpmn:conditionExpression>
               </bpmn:sequenceFlow>
               <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
             </bpmn:process>
           </bpmn:definitions>"#;
        assert!(parse_bpmn(xml).is_ok(), "{:?}", parse_bpmn(xml).err());
    }

    #[test]
    fn receive_task_message_ref_is_modelled() {
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
             <bpmn:message id="M" name="go">
               <bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements>
             </bpmn:message>
             <bpmn:process id="p" isExecutable="true">
               <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
               <bpmn:receiveTask id="r" messageRef="M"><bpmn:incoming>f1</bpmn:incoming></bpmn:receiveTask>
               <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="r" />
             </bpmn:process>
           </bpmn:definitions>"#;
        let defs = parse_bpmn(xml).expect("a receive task's messageRef is modelled (#2751)");
        let kind = defs
            .first()
            .and_then(|d| d.element("r"))
            .map(|e| e.kind.clone())
            .expect("receive task is built");
        assert_eq!(
            kind,
            crate::model::ElementKind::ReceiveTask {
                message_name: "go".into(),
                correlation_key: "k".into(),
            }
        );
    }

    #[test]
    fn receive_task_for_compensation_is_rejected_false_is_accepted() {
        let xml = |v: &str| {
            format!(
                r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
             <bpmn:process id="p" isExecutable="true">
               <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
               <bpmn:receiveTask id="r" isForCompensation="{v}"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:receiveTask>
               <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
               <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="r" />
               <bpmn:sequenceFlow id="f2" sourceRef="r" targetRef="e" />
             </bpmn:process>
           </bpmn:definitions>"#
            )
        };
        for v in ["true", "TRUE", "True", "tRuE"] {
            assert!(
                matches!(
                    parse_bpmn(&xml(v)),
                    Err(ParseError::UnsupportedAttribute { ref attribute, ref element_id, .. })
                        if attribute == "isForCompensation" && element_id == "r"
                ),
                "{v}: {:?}",
                parse_bpmn(&xml(v))
            );
        }
        assert!(
            parse_bpmn(&xml("false")).is_ok(),
            "{:?}",
            parse_bpmn(&xml("false")).err()
        );
    }

    /// Every event placement that accepts `parallelMultiple` (catch, boundary,
    /// start) rejects a multi-definition event instead of silently building one
    /// trigger (#2710).
    #[test]
    fn multi_definition_catch_events_are_rejected() {
        let defs = r#"<bpmn:signalEventDefinition signalRef="S" /><bpmn:timerEventDefinition><bpmn:timeDuration>PT1S</bpmn:timeDuration></bpmn:timerEventDefinition>"#;
        let catch = format!(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
             <bpmn:signal id="S" name="sig" />
             <bpmn:process id="p" isExecutable="true">
               <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
               <bpmn:intermediateCatchEvent id="c" parallelMultiple="true"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>{defs}</bpmn:intermediateCatchEvent>
               <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
               <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="c" />
               <bpmn:sequenceFlow id="f2" sourceRef="c" targetRef="e" />
             </bpmn:process>
           </bpmn:definitions>"#
        );
        assert!(
            matches!(parse_bpmn(&catch), Err(ParseError::InvalidProcess { ref reason, .. }) if reason.contains("more than one event definition")),
            "{:?}",
            parse_bpmn(&catch)
        );
        let single = catch.replace(r#"<bpmn:signalEventDefinition signalRef="S" />"#, "");
        assert!(
            parse_bpmn(&single).is_ok(),
            "{:?}",
            parse_bpmn(&single).err()
        );

        let boundary = format!(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
             <bpmn:signal id="S" name="sig" />
             <bpmn:process id="p" isExecutable="true">
               <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
               <bpmn:task id="t"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:task>
               <bpmn:boundaryEvent id="b" attachedToRef="t" parallelMultiple="true"><bpmn:outgoing>f3</bpmn:outgoing>{defs}</bpmn:boundaryEvent>
               <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
               <bpmn:endEvent id="e2"><bpmn:incoming>f3</bpmn:incoming></bpmn:endEvent>
               <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t" />
               <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e" />
               <bpmn:sequenceFlow id="f3" sourceRef="b" targetRef="e2" />
             </bpmn:process>
           </bpmn:definitions>"#
        );
        assert!(
            matches!(parse_bpmn(&boundary), Err(ParseError::InvalidBoundaryEvent { ref reason, .. }) if reason.contains("more than one event definition")),
            "{:?}",
            parse_bpmn(&boundary)
        );
        let single = boundary.replace(r#"<bpmn:signalEventDefinition signalRef="S" />"#, "");
        assert!(
            parse_bpmn(&single).is_ok(),
            "{:?}",
            parse_bpmn(&single).err()
        );
    }

    #[test]
    fn message_throw_without_task_definition_is_rejected_with_one_is_accepted() {
        for tag in ["intermediateThrowEvent", "endEvent"] {
            let bare = compensation_throw(tag, "").replace(
                "<bpmn:compensateEventDefinition  />",
                "<bpmn:messageEventDefinition messageRef=\"M\" />",
            );
            assert!(bare.contains("messageEventDefinition"), "{bare}");
            assert!(
                matches!(parse_bpmn(&bare), Err(ParseError::InvalidMessageEvent { ref reason, .. }) if reason.contains("'throw'")),
                "{tag}: {:?}",
                parse_bpmn(&bare)
            );
            let worker = bare.replace(
                "<bpmn:messageEventDefinition",
                "<bpmn:extensionElements><zeebe:taskDefinition xmlns:zeebe=\"http://camunda.org/schema/zeebe/1.0\" type=\"pub\" /></bpmn:extensionElements><bpmn:messageEventDefinition",
            );
            assert!(
                parse_bpmn(&worker).is_ok(),
                "{tag}: {:?}",
                parse_bpmn(&worker)
            );
        }
    }

    #[test]
    fn signal_and_error_refs_on_unsupported_placements_are_rejected() {
        for tag in ["intermediateThrowEvent", "endEvent"] {
            let xml = compensation_throw(tag, "").replace(
                "<bpmn:compensateEventDefinition  />",
                "<bpmn:signalEventDefinition signalRef=\"S\" />",
            );
            assert!(
                matches!(
                    parse_bpmn(&xml),
                    Err(ParseError::UnsupportedAttribute { ref attribute, ref element_id, .. })
                        if attribute == "signalRef" && element_id == "throw"
                ),
                "{tag}: {:?}",
                parse_bpmn(&xml)
            );
        }
        // An error intermediate throw is a pass-through: its errorRef would be
        // dropped. (An error end event is supported.)
        let xml = compensation_throw("intermediateThrowEvent", "")
            .replace(
                "<bpmn:compensateEventDefinition  />",
                "<bpmn:errorEventDefinition errorRef=\"Err\" />",
            )
            .replace(
                "<bpmn:process ",
                "<bpmn:error id=\"Err\" errorCode=\"E\" /><bpmn:process ",
            );
        assert!(
            matches!(
                parse_bpmn(&xml),
                Err(ParseError::UnsupportedAttribute { ref attribute, ref element_id, .. })
                    if attribute == "errorRef" && element_id == "throw"
            ),
            "error throw: {:?}",
            parse_bpmn(&xml)
        );
        assert!(super::rule_for("signalEventDefinition", "signalRef").is_some());
    }

    #[test]
    fn parser_read_children_are_in_the_table() {
        for tag in super::PARSER_READ_CHILDREN {
            assert!(
                rule_for(tag, "id").is_some(),
                "{tag} missing from ATTRIBUTE_TABLE"
            );
        }
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL">
             <bpmn:process id="p" isExecutable="true">
               <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
               <bpmn:endEvent id="e"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
               <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="e">
                 <bpmn:conditionExpression bogus="x">=true</bpmn:conditionExpression>
               </bpmn:sequenceFlow>
             </bpmn:process>
           </bpmn:definitions>"#;
        assert!(
            matches!(parse_bpmn(xml), Err(ParseError::UnsupportedAttribute { ref attribute, .. }) if attribute == "bogus"),
            "{:?}",
            parse_bpmn(xml)
        );
    }

    /// The table is the one source of truth: no tag appears twice, and no
    /// attribute is listed twice for one tag (a duplicate would make the
    /// first-match lookup order-dependent).
    #[test]
    fn attribute_table_has_no_duplicates() {
        let mut tags = std::collections::BTreeSet::new();
        for (tag, groups) in ATTRIBUTE_TABLE {
            assert!(tags.insert(*tag), "tag {tag} listed twice");
            let mut names = std::collections::BTreeSet::new();
            for (name, _) in super::COMMON
                .iter()
                .chain(groups.iter().flat_map(|g| g.iter()))
            {
                assert!(names.insert(*name), "{tag}.{name} listed twice");
            }
        }
        assert!(rule_for("process", "anything").is_none());
        assert!(matches!(rule_for("task", "loopy"), Some(None)));
    }
}
