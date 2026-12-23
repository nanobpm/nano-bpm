//! #4128 — a rolling upgrade from a release before v0.24.0 must not diverge on
//! the sequence-flow id (#3241). Such a release drops the unknown `flow_id`
//! member when it decodes a replicated definition, so the replication leader
//! strips the ids from a deployment while such a member is present
//! ([`Command::strip_sequence_flow_ids`]). These tests pin the stripped entry:
//! it encodes exactly as an old release decodes it, so both journal the same
//! events, and every carrier of a definition is covered.
#![cfg(feature = "serde")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use nanobpmn_engine_core::bpmn::parse_bpmn;
use nanobpmn_engine_core::{Command, DeploymentBundle, Engine, Event, ProcessDefinition};

const XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="d" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="p" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>f1</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>"#;

fn parsed() -> ProcessDefinition {
    parse_bpmn(XML).unwrap().remove(0)
}

fn json(command: &Command) -> String {
    serde_json::to_string(command).unwrap()
}

/// What a release without the field decodes: the JSON with every `flow_id`
/// member removed.
fn as_old_release_decodes(encoded: &str) -> serde_json::Value {
    fn drop_flow_id(v: &mut serde_json::Value) {
        match v {
            serde_json::Value::Object(map) => {
                map.remove("flow_id");
                map.values_mut().for_each(drop_flow_id);
            }
            serde_json::Value::Array(items) => items.iter_mut().for_each(drop_flow_id),
            _ => {}
        }
    }
    let mut v: serde_json::Value = serde_json::from_str(encoded).unwrap();
    drop_flow_id(&mut v);
    v
}

fn taken_flow_ids(command: Command) -> Vec<Option<String>> {
    let mut engine = Engine::new();
    engine.apply_command(command).unwrap();
    engine
        .apply_command(Command::create_instance("p"))
        .unwrap()
        .into_iter()
        .filter_map(|e| match e {
            Event::SequenceFlowTaken { flow_id, .. } => Some(flow_id.map(|f| f.to_string())),
            _ => None,
        })
        .collect()
}

#[test]
fn a_parsed_definition_carries_the_flow_id_until_stripped() {
    // Red guard: without the strip the entry carries the member an old
    // release drops, so the two sides decode different definitions.
    let full = Command::DeployProcess(parsed());
    assert!(json(&full).contains("\"flow_id\":\"f1\""));
    assert_ne!(
        as_old_release_decodes(&json(&full)),
        serde_json::from_str::<serde_json::Value>(&json(&full)).unwrap()
    );
    assert_eq!(taken_flow_ids(full), vec![Some("f1".to_string())]);

    let mut stripped = Command::DeployProcess(parsed());
    assert!(stripped.strip_sequence_flow_ids());
    let encoded = json(&stripped);
    assert!(!encoded.contains("flow_id"), "{encoded}");
    assert_eq!(
        as_old_release_decodes(&encoded),
        serde_json::from_str::<serde_json::Value>(&encoded).unwrap(),
        "a stripped entry decodes the same on an old release"
    );
    assert_eq!(taken_flow_ids(stripped.clone()), vec![None]);
    assert!(
        !stripped.strip_sequence_flow_ids(),
        "a second strip finds nothing"
    );
}

#[test]
fn every_deployment_carrier_is_stripped() {
    let bundle = DeploymentBundle {
        processes: vec![parsed()],
        decisions: Vec::new(),
        forms: Vec::new(),
        resources: Vec::new(),
    };
    let deployed = Event::ProcessDeployed {
        deployment_key: 1,
        process_definition_key: 2,
        version: 1,
        process: parsed(),
    };
    let staged = Event::DeploymentInstallStaged {
        records: vec![deployed.clone()],
        unit: 0,
        seq: 0,
        marked: false,
    };
    let carriers = [
        Command::DeployResources(vec![parsed(), parsed()]),
        Command::DeployBundle(bundle),
    ];
    for mut command in carriers {
        assert!(json(&command).contains("flow_id"));
        assert!(command.strip_sequence_flow_ids(), "{command:?}");
        assert!(!json(&command).contains("flow_id"), "{command:?}");
    }
    let mut other = Command::create_instance("p");
    assert!(!other.strip_sequence_flow_ids());
    // An install copies a definition partition 0 already committed: it keeps
    // that deployment's ids even when the gate is closed (an unreachable
    // member), or other partitions would hold an id-less copy of a version
    // partition 0 holds with ids (#4128 review).
    let mut install = Command::InstallDeployment {
        events: vec![deployed, staged],
        stage: Default::default(),
        fragment: None,
    };
    let before = json(&install);
    assert!(before.contains("flow_id"));
    assert!(!install.strip_sequence_flow_ids());
    assert_eq!(json(&install), before);
}
