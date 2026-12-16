//! #3241: `SequenceFlowTaken` carries the taken flow's BPMN id, so two flows
//! with the same endpoints stay distinct.
use super::*;

const XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
    xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI"
    xmlns:dc="http://www.omg.org/spec/DD/20100524/DC"
    xmlns:di="http://www.omg.org/spec/DD/20100524/DI" id="d">
  <bpmn:process id="twin" isExecutable="true">
    <bpmn:startEvent id="s" />
    <bpmn:parallelGateway id="fork" />
    <bpmn:parallelGateway id="join" />
    <bpmn:endEvent id="e" />
    <bpmn:sequenceFlow id="f_start" sourceRef="s" targetRef="fork" />
    <bpmn:sequenceFlow id="f_upper" sourceRef="fork" targetRef="join" />
    <bpmn:sequenceFlow id="f_lower" sourceRef="fork" targetRef="join" />
    <bpmn:sequenceFlow id="f_end" sourceRef="join" targetRef="e" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dia">
    <bpmndi:BPMNPlane id="plane" bpmnElement="twin">
      <bpmndi:BPMNShape id="s_di" bpmnElement="s"><dc:Bounds x="0" y="40" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="fork_di" bpmnElement="fork"><dc:Bounds x="80" y="33" width="50" height="50" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="join_di" bpmnElement="join"><dc:Bounds x="200" y="33" width="50" height="50" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="e_di" bpmnElement="e"><dc:Bounds x="300" y="40" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f_start_di" bpmnElement="f_start"><di:waypoint x="36" y="58" /><di:waypoint x="80" y="58" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_upper_di" bpmnElement="f_upper"><di:waypoint x="105" y="33" /><di:waypoint x="105" y="0" /><di:waypoint x="225" y="0" /><di:waypoint x="225" y="33" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_lower_di" bpmnElement="f_lower"><di:waypoint x="105" y="83" /><di:waypoint x="105" y="120" /><di:waypoint x="225" y="120" /><di:waypoint x="225" y="83" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f_end_di" bpmnElement="f_end"><di:waypoint x="250" y="58" /><di:waypoint x="300" y="58" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

#[test]
fn taken_flows_carry_their_bpmn_ids_even_with_shared_endpoints() {
    let def = crate::bpmn::parse_bpmn(XML).unwrap().remove(0);
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let events = engine
        .apply_command(Command::create_instance("twin"))
        .unwrap();
    let mut ids: Vec<(String, String, Option<String>)> = events
        .iter()
        .filter_map(|e| match e {
            Event::SequenceFlowTaken {
                from, to, flow_id, ..
            } => Some((from.clone(), to.clone(), flow_id.clone())),
            _ => None,
        })
        .collect();
    ids.sort();
    let some = |s: &str| Some(s.to_string());
    assert_eq!(
        ids,
        vec![
            ("fork".into(), "join".into(), some("f_lower")),
            ("fork".into(), "join".into(), some("f_upper")),
            ("join".into(), "e".into(), some("f_end")),
            ("s".into(), "fork".into(), some("f_start")),
        ]
    );
}

#[test]
fn a_builder_flow_without_an_id_takes_none() {
    let def = ProcessBuilder::new("plain")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .unwrap();
    let mut engine = Engine::new();
    engine.apply_command(Command::DeployProcess(def)).unwrap();
    let events = engine
        .apply_command(Command::create_instance("plain"))
        .unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        Event::SequenceFlowTaken { flow_id: None, .. }
    )));
}
