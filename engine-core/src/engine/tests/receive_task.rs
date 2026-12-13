//! #2751: a `receiveTask` with a `messageRef` waits for the message (Zeebe
//! parity) instead of running as a pass-through — including attached boundary
//! events and multi-instance.
use super::*;

const NS: &str = r#"xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0""#;

fn deploy(xml: &str) -> Engine {
    let process = crate::bpmn::parse_bpmn(xml).unwrap().remove(0);
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(process))
        .unwrap();
    engine
}

fn start(engine: &mut Engine, variables: &[(&str, Value)]) -> Key {
    engine
        .apply_command_at(Command::create_instance_with("p", vars(variables)), 1_000)
        .unwrap()
        .iter()
        .find_map(|e| e.instance_key())
        .unwrap()
}

fn open_subs(engine: &Engine, name: &str) -> Vec<String> {
    engine
        .message_subscriptions()
        .into_iter()
        .filter(|s| s.message_name == name && s.state == state::MessageSubscriptionState::Open)
        .map(|s| s.correlation_key.clone())
        .collect()
}

fn completed(events: &[Event], id: &str) -> bool {
    events
        .iter()
        .any(|e| matches!(e, Event::ElementCompleted { element_id, .. } if element_id == id))
}

fn message(id: &str, name: &str, key: &str) -> String {
    format!(
        r#"<bpmn:message id="{id}" name="{name}"><bpmn:extensionElements><zeebe:subscription correlationKey="{key}" /></bpmn:extensionElements></bpmn:message>"#
    )
}

// zeebe-cells: element:ReceiveTask
#[test]
fn receive_task_waits_for_its_message_then_completes() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=orderId")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(&mut engine, &[("orderId", Value::Str("A".into()))]);

    // RED before #2751: the receive task was a pass-through and the instance
    // completed immediately without any subscription.
    assert!(!engine.is_completed(instance_key));
    assert_eq!(open_subs(&engine, "go"), vec!["A".to_string()]);

    let fired = engine.correlate_message("go", "B", BTreeMap::new(), 0);
    assert!(!completed(&fired, "wait"));
    assert!(!engine.is_completed(instance_key));

    let fired = engine.correlate_message(
        "go",
        "A",
        BTreeMap::from([("paid".to_string(), Value::Bool(true))]),
        0,
    );
    assert!(completed(&fired, "wait"));
    assert!(fired.iter().any(|e| matches!(
        e,
        Event::VariablesUpdated { variables, .. } if variables.get("paid") == Some(&Value::Bool(true))
    )));
    assert!(engine.is_completed(instance_key));
    assert_eq!(
        crate::model::ElementKind::ReceiveTask {
            message_name: "go".into(),
            correlation_key: "orderId".into(),
        }
        .type_name(),
        "RECEIVE_TASK"
    );
}

#[test]
fn interrupting_message_boundary_on_receive_task_withdraws_its_subscription() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:boundaryEvent id="b" attachedToRef="wait"><bpmn:messageEventDefinition messageRef="C" /></bpmn:boundaryEvent>
          <bpmn:endEvent id="e" />
          <bpmn:endEvent id="cancelled" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
          <bpmn:sequenceFlow id="f2" sourceRef="b" targetRef="cancelled" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=k"),
        message("C", "cancel", "=k")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(&mut engine, &[("k", Value::Str("A".into()))]);
    assert_eq!(open_subs(&engine, "go"), vec!["A".to_string()]);
    assert_eq!(open_subs(&engine, "cancel"), vec!["A".to_string()]);

    let fired = engine.correlate_message("cancel", "A", BTreeMap::new(), 0);
    assert!(completed(&fired, "cancelled"));
    assert!(!completed(&fired, "wait"));
    assert!(engine.is_completed(instance_key));
    // The task's own subscription was withdrawn with the task.
    assert!(open_subs(&engine, "go").is_empty());
    let fired = engine.correlate_message("go", "A", BTreeMap::new(), 0);
    assert!(!fired
        .iter()
        .any(|e| matches!(e, Event::MessageCorrelated { .. })));
}

#[test]
fn timer_boundary_on_receive_task_fires_and_correlation_disarms_it() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M" />
          <bpmn:boundaryEvent id="t" attachedToRef="wait"><bpmn:timerEventDefinition><bpmn:timeDuration>PT5S</bpmn:timeDuration></bpmn:timerEventDefinition></bpmn:boundaryEvent>
          <bpmn:endEvent id="e" />
          <bpmn:endEvent id="late" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
          <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="late" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=k")
    );
    // Timer wins: the task is interrupted and its subscription withdrawn.
    let mut engine = deploy(&xml);
    let a = start(&mut engine, &[("k", Value::Str("A".into()))]);
    let fired = engine.trigger_timers(6_000);
    assert!(completed(&fired, "late"));
    assert!(engine.is_completed(a));
    assert!(open_subs(&engine, "go").is_empty());

    // Message wins: the timer is disarmed with the task's completion.
    let mut engine = deploy(&xml);
    let b = start(&mut engine, &[("k", Value::Str("B".into()))]);
    let fired = engine.correlate_message("go", "B", BTreeMap::new(), 0);
    assert!(completed(&fired, "e"));
    assert!(engine.is_completed(b));
    assert!(engine.trigger_timers(60_000).is_empty());
}

#[test]
fn multi_instance_receive_task_waits_for_one_message_per_element() {
    let xml = format!(
        r#"<bpmn:definitions {NS}>{}
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:receiveTask id="wait" messageRef="M">
            <bpmn:multiInstanceLoopCharacteristics>
              <bpmn:extensionElements>
                <zeebe:loopCharacteristics inputCollection="=items" inputElement="item" />
              </bpmn:extensionElements>
            </bpmn:multiInstanceLoopCharacteristics>
          </bpmn:receiveTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="wait" />
          <bpmn:sequenceFlow id="f1" sourceRef="wait" targetRef="e" />
        </bpmn:process></bpmn:definitions>"#,
        message("M", "go", "=item")
    );
    let mut engine = deploy(&xml);
    let instance_key = start(
        &mut engine,
        &[(
            "items",
            Value::List(vec![Value::Str("x".into()), Value::Str("y".into())]),
        )],
    );
    let mut keys = open_subs(&engine, "go");
    keys.sort();
    assert_eq!(keys, vec!["x".to_string(), "y".to_string()]);

    engine.correlate_message("go", "x", BTreeMap::new(), 0);
    assert!(!engine.is_completed(instance_key));
    engine.correlate_message("go", "y", BTreeMap::new(), 0);
    assert!(engine.is_completed(instance_key));
}
