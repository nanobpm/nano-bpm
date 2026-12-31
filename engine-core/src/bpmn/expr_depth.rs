//! Deploy-time FEEL nesting-depth check over the BUILT model (#2301, #2377).
//!
//! The check reads the expression fields of the [`ProcessDefinition`] the
//! walker produced, not the raw XML. That makes the walker the single source
//! of truth for what is executable: a value the walker ignores (documentation,
//! diagram interchange, a stray vendor child, an unreferenced `<message>`)
//! never reaches the model, so it is never judged. And a value the walker
//! captures is judged exactly as the runtime will read it.
//!
//! Every struct and enum is destructured exhaustively, without `..`, so a new
//! model field or `ElementKind` variant fails to compile here until someone
//! decides whether it carries FEEL. That keeps this check and the model from
//! drifting apart.

use crate::model::{
    AdHocInnerFlow, AdHocSubProcessDef, AdHocTool, AdHocToolKind, Condition, Element, ElementKind,
    EventSubProcessTrigger, ExecutionListener, IoMapping, Mapping, MultiInstance,
    ProcessDefinition, SequenceFlow, TaskListener, TimerDef, UserTaskProps,
};

/// How the runtime reads a field.
#[derive(Clone, Copy)]
enum Feel {
    /// FEEL only when it carries a leading `=` (otherwise a literal).
    Marked,
    /// Always FEEL; the `=` marker is optional.
    Always,
}

fn over_deep(value: &str, rule: Feel) -> bool {
    let feel = match rule {
        Feel::Marked => value.trim_start().starts_with('='),
        Feel::Always => !value.trim().is_empty(),
    };
    feel && crate::feel::exceeds_max_nesting_depth(value)
}

/// Collects the result: the first owner whose field is over-deep.
struct Check {
    hit: Option<String>,
}

impl Check {
    fn field(&mut self, owner: &str, value: &str, rule: Feel) {
        if self.hit.is_none() && over_deep(value, rule) {
            self.hit = Some(format!("element '{owner}'"));
        }
    }

    fn opt(&mut self, owner: &str, value: &Option<String>, rule: Feel) {
        if let Some(v) = value {
            self.field(owner, v, rule);
        }
    }

    /// A sequence flow carries no id in the model, so it is named by its
    /// source and target elements.
    fn condition(&mut self, from: &str, to: &str, condition: &Option<Condition>) {
        if let Some(Condition { expression }) = condition {
            if self.hit.is_none() && over_deep(expression, Feel::Always) {
                self.hit = Some(format!("sequence flow '{from}' -> '{to}'"));
            }
        }
    }

    fn io(&mut self, owner: &str, io: &IoMapping) {
        let IoMapping { inputs, outputs } = io;
        for Mapping { source, target: _ } in inputs.iter().chain(outputs) {
            self.field(owner, source, Feel::Marked);
        }
    }

    fn timer(&mut self, owner: &str, timer: &TimerDef) {
        let TimerDef { kind: _, expr } = timer;
        self.field(owner, expr, Feel::Marked);
    }

    fn user_task(&mut self, owner: &str, props: &UserTaskProps) {
        let UserTaskProps {
            assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
            // Form references are resolved literally.
            form_id: _,
            form_binding_type: _,
            form_version_tag: _,
            external_form_reference: _,
        } = props;
        for v in [
            assignee,
            candidate_groups,
            candidate_users,
            due_date,
            follow_up_date,
            priority,
        ] {
            self.opt(owner, v, Feel::Marked);
        }
    }

    fn multi_instance(&mut self, owner: &str, mi: &MultiInstance) {
        let MultiInstance {
            input_collection,
            input_element: _,
            output_collection: _,
            output_element,
            completion_condition,
            cancel_remaining_instances: _,
            sequential: _,
        } = mi;
        self.field(owner, input_collection, Feel::Always);
        self.opt(owner, output_element, Feel::Always);
        self.opt(owner, completion_condition, Feel::Always);
    }

    fn kind(&mut self, owner: &str, kind: &ElementKind) {
        match kind {
            ElementKind::ServiceTask {
                job_type,
                priority,
                agent_type: _,
                custom_headers: _,
                linked_resources: _,
            } => {
                self.field(owner, job_type, Feel::Marked);
                self.opt(owner, priority, Feel::Marked);
            }
            ElementKind::BusinessRuleTask {
                decision_id,
                result_variable: _,
            } => self.field(owner, decision_id, Feel::Marked),
            ElementKind::UserTask(props) => self.user_task(owner, props),
            ElementKind::MessageIntermediateCatchEvent {
                message_name,
                correlation_key,
            }
            | ElementKind::ReceiveTask {
                message_name,
                correlation_key,
            }
            | ElementKind::MessageBoundaryEvent {
                message_name,
                correlation_key,
                attached_to: _,
                interrupting: _,
            } => {
                self.field(owner, message_name, Feel::Marked);
                self.field(owner, correlation_key, Feel::Always);
            }
            ElementKind::MessageStartEvent { message_name } => {
                self.field(owner, message_name, Feel::Marked)
            }
            ElementKind::SignalIntermediateCatchEvent { signal_name }
            | ElementKind::SignalBoundaryEvent {
                signal_name,
                attached_to: _,
                interrupting: _,
            } => self.field(owner, signal_name, Feel::Marked),
            ElementKind::ConditionalStartEvent { condition }
            | ElementKind::ConditionalIntermediateCatchEvent { condition }
            | ElementKind::ConditionalBoundaryEvent {
                condition,
                attached_to: _,
                interrupting: _,
            } => self.field(owner, condition, Feel::Always),
            ElementKind::EventSubProcess {
                start_event: _,
                trigger,
                interrupting: _,
            } => match trigger {
                EventSubProcessTrigger::Message {
                    message_name,
                    correlation_key,
                } => {
                    self.field(owner, message_name, Feel::Marked);
                    self.field(owner, correlation_key, Feel::Always);
                }
                EventSubProcessTrigger::Timer(timer) => self.timer(owner, timer),
                EventSubProcessTrigger::Signal { signal_name } => {
                    self.field(owner, signal_name, Feel::Marked)
                }
                EventSubProcessTrigger::Conditional { condition } => {
                    self.field(owner, condition, Feel::Always)
                }
                EventSubProcessTrigger::Error { error_code: _ }
                | EventSubProcessTrigger::Escalation { escalation_code: _ } => {}
            },
            ElementKind::ScriptTask {
                expression,
                result_variable: _,
            } => self.field(owner, expression, Feel::Always),
            ElementKind::CallActivity {
                called_process_id,
                propagate_all_parent_variables: _,
                propagate_all_child_variables: _,
            } => self.field(owner, called_process_id, Feel::Marked),
            ElementKind::AgentTask {
                agent_type: _,
                job_type,
                definition: _,
                limits: _,
            } => self.opt(owner, job_type, Feel::Marked),
            // No FEEL-bearing fields: codes, link names, ids and durations
            // already resolved to numbers are literal.
            ElementKind::StartEvent
            | ElementKind::EndEvent
            | ElementKind::TerminateEndEvent
            | ElementKind::ErrorEndEvent { error_code: _ }
            | ElementKind::ExclusiveGateway
            | ElementKind::ParallelGateway
            | ElementKind::InclusiveGateway
            | ElementKind::EventBasedGateway
            | ElementKind::ErrorBoundaryEvent {
                attached_to: _,
                error_code: _,
            }
            | ElementKind::TimerIntermediateCatchEvent { duration_millis: _ }
            | ElementKind::TimerBoundaryEvent {
                attached_to: _,
                duration_millis: _,
                interrupting: _,
                repeating: _,
            }
            | ElementKind::TimerStartEvent {
                interval_millis: _,
                repeating: _,
            }
            | ElementKind::SubProcess { start_event: _ }
            | ElementKind::EscalationThrowEvent { escalation_code: _ }
            | ElementKind::EscalationBoundaryEvent {
                attached_to: _,
                escalation_code: _,
                interrupting: _,
            }
            | ElementKind::IntermediateThrowEvent
            | ElementKind::LinkIntermediateThrowEvent { link_name: _ }
            | ElementKind::LinkIntermediateCatchEvent { link_name: _ }
            | ElementKind::Task
            | ElementKind::CompensationBoundaryEvent {
                attached_to: _,
                handler: _,
            }
            | ElementKind::CompensationThrowEvent
            | ElementKind::CompensationActivityThrowEvent { .. } => {}
        }
    }

    fn element(&mut self, element: &Element) {
        let Element {
            id,
            kind,
            name: _,
            outgoing,
            parent: _,
            io,
            timer,
            retries,
            multi_instance,
            start_listeners,
            end_listeners,
            task_listeners,
            properties: _,
        } = element;
        self.kind(id, kind);
        self.io(id, io);
        if let Some(timer) = timer {
            self.timer(id, timer);
        }
        self.opt(id, retries, Feel::Marked);
        if let Some(mi) = multi_instance {
            self.multi_instance(id, mi);
        }
        for listener in start_listeners.iter().chain(end_listeners) {
            self.listener(id, listener);
        }
        for TaskListener {
            event_type: _,
            job_type,
            retries,
        } in task_listeners
        {
            self.field(id, job_type, Feel::Marked);
            self.opt(id, retries, Feel::Marked);
        }
        for SequenceFlow {
            to,
            condition,
            is_default: _,
            id: _,
        } in outgoing
        {
            self.condition(id, to, condition);
        }
    }

    fn listener(&mut self, id: &str, listener: &ExecutionListener) {
        let ExecutionListener {
            event_type: _,
            job_type,
            retries,
        } = listener;
        self.field(id, job_type, Feel::Marked);
        self.opt(id, retries, Feel::Marked);
    }

    fn adhoc(&mut self, def: &AdHocSubProcessDef) {
        let AdHocSubProcessDef {
            container_id,
            impl_type: _,
            completion_condition,
            active_elements_collection,
            output_collection: _,
            output_element,
            cancel_remaining_instances: _,
            tools,
            inner_flows,
            compensation: _,
            end_listeners,
        } = def;
        for listener in end_listeners {
            self.listener(container_id, listener);
        }
        self.opt(container_id, completion_condition, Feel::Always);
        self.opt(container_id, active_elements_collection, Feel::Always);
        self.opt(container_id, output_element, Feel::Always);
        for AdHocTool {
            element_id,
            name: _,
            kind,
            io,
            properties: _,
        } in tools
        {
            match kind {
                AdHocToolKind::ServiceTask { job_type, priority } => {
                    self.field(element_id, job_type, Feel::Marked);
                    self.opt(element_id, priority, Feel::Marked);
                }
                AdHocToolKind::UserTask(props) => self.user_task(element_id, props),
                AdHocToolKind::ScriptTask {
                    expression,
                    result_variable: _,
                } => self.field(element_id, expression, Feel::Always),
                AdHocToolKind::CallActivity {
                    process_id,
                    propagate_all_parent_variables: _,
                    propagate_all_child_variables: _,
                } => self.opt(element_id, process_id, Feel::Marked),
                AdHocToolKind::SubProcess { start_event: _ }
                | AdHocToolKind::CompensationThrow { activity_ref: _ }
                | AdHocToolKind::Other => {}
            }
            self.io(element_id, io);
        }
        for AdHocInnerFlow {
            from,
            to,
            condition,
            id: _,
        } in inner_flows
        {
            self.condition(from, to, condition);
        }
    }
}

/// A description (`element 'x'` or `sequence flow 'a' -> 'b'`) of the owner of the
/// first expression in `def` the runtime would evaluate that nests deeper than
/// the FEEL parser's maximum depth, if any.
pub(crate) fn over_deep_expression(def: &ProcessDefinition) -> Option<String> {
    let ProcessDefinition {
        id: _,
        name: _,
        elements,
        start_event: _,
        xml: _,
        adhoc,
        start_form_id: _,
    } = def;
    let mut check = Check { hit: None };
    for element in elements.values() {
        check.element(element);
    }
    for def in adhoc {
        check.adhoc(def);
    }
    check.hit
}
