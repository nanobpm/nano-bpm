//! A go-live while clients write and timers come due.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nano_server_storage::handover::Record;
use nanobpmn_engine_core::Event;

use super::harness::*;

/// Under load: no acknowledged write is lost, jobs handed out before the
/// switch stay locked and complete once on the new leader, keys do not
/// collide, search results match, and the old source stays fenced.
#[test]
fn a_go_live_under_load_moves_everything_once() {
    let pair = Pair::under_load("load", None);
    go_live_under_load(&pair, true);
}

/// `same_schema`: both sides are one build, so their read models are equal
/// row for row. A newer standby may have migrated its own.
pub(super) fn go_live_under_load(pair: &Pair, same_schema: bool) {
    let mut source = pair.source(&[WHOLE_JOURNAL]);
    let mut acked = create_n(source.port, 30);
    pair.attach();
    let mut jobs = activate(source.port, 10, 600_000);
    assert_eq!(jobs.len(), 10);
    let locked: Vec<String> = jobs.iter().map(|(job, _)| job.clone()).collect();

    let pace = Pace::new();
    pace.limit();
    let writers = Writers::start(3, source.port, "demo", Duration::from_millis(5), &pace);
    // The load is real: a background create is acknowledged after the attach
    // before the go-live starts, and the writers keep going through it.
    until("a background create is acknowledged", || {
        writers.created.load(Ordering::Relaxed) > 0
    });
    let (code, out, err) = pair.go_live_under_load(&pace, &[]);
    add_new(&mut acked, writers.stop());
    assert_eq!(code, 0, "go-live: {err}");
    assert!(out.contains("STANDBY_LEADING"), "{out}");
    source.restarted();
    is_fenced(source.port);
    assert_eq!(pair.leaders(), (false, true));
    if same_schema {
        // The history both sides hold at the fence is the same, row for row.
        let history = |dir: &Path| rows(&dir.join("read-model.sqlite"));
        let (old, new) = (history(&pair.source_dir()), history(&pair.standby_dir()));
        assert!(old["process_instances"].len() >= acked.len());
        for (table, rows) in &old {
            assert_eq!(Some(rows), new.get(table), "table {table}");
        }
    }

    // The writers' last creates may have gone without a reply.
    let others = Others::Unacknowledged;
    holds_one_job_each(&pair.standby_dir(), &acked, others);
    let leader = Node::boot(&pair.standby_dir(), &[WHOLE_JOURNAL]);
    holds_all(leader.port, &acked);
    jobs.extend(activate_all(leader.port));
    one_each("job", &jobs, &acked);
    for job in &locked {
        assert_eq!(complete(leader.port, job), Some(204));
        let again = complete(leader.port, job).expect("an answer");
        assert_ne!(again, 204, "completed twice");
    }
    add_new(&mut acked, create_n(leader.port, 5));
    holds_all(leader.port, &acked);
    // The jobs handed out above stay locked or are completed, so this adds
    // only those of the new leader's own creates, or a job handed out twice.
    jobs.extend(activate_all(leader.port));
    one_each("job", &jobs, &acked);

    // The fence outlives a restart of the source.
    source.kill();
    let source = pair.source(&[WHOLE_JOURNAL]);
    is_fenced(source.port);

    // On disk: every instance waits with one job, but the completed ones, which
    // have ended.
    drop((source, leader));
    jobs.retain(|(job, _)| locked.contains(job));
    for (_, instance) in &jobs {
        acked.remove(instance);
    }
    let (engine, _) = recover_copy(&pair.standby_dir());
    audit(engine.state(), &acked, &jobs, others);
    // In the journals: one creation per instance, one completion per job.
    let events = whole_journal(&pair.standby_dir());
    let (mut created, mut completed) = (BTreeSet::new(), BTreeSet::new());
    for e in &events {
        match e {
            Event::ProcessInstanceCreated { instance_key, .. } => {
                assert!(created.insert(*instance_key));
            }
            Event::JobCompleted { job_key, .. } => assert!(completed.insert(*job_key)),
            _ => {}
        }
    }
    for job in &locked {
        assert!(completed.contains(&job.parse().unwrap()), "{job} is lost");
    }
}

const TIMER_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" id="d" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="waits" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="wait" />
    <bpmn:intermediateCatchEvent id="wait"><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:timerEventDefinition id="t"><bpmn:timeDuration xsi:type="bpmn:tFormalExpression">PT2S</bpmn:timeDuration></bpmn:timerEventDefinition>
    </bpmn:intermediateCatchEvent>
    <bpmn:sequenceFlow id="f2" sourceRef="wait" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg"><bpmndi:BPMNPlane id="pl" bpmnElement="waits">
    <bpmndi:BPMNShape id="s1" bpmnElement="start"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s2" bpmnElement="wait"><dc:Bounds x="190" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s3" bpmnElement="end"><dc:Bounds x="280" y="100" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="e1" bpmnElement="f1"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e2" bpmnElement="f2"><di:waypoint x="226" y="118" /><di:waypoint x="280" y="118" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

/// Timers that come due before, during and after the switch each fire once.
#[test]
fn timers_around_a_go_live_fire_once() {
    let pair = Pair::new("timers");
    let source = pair.source(&[WHOLE_JOURNAL]);
    deploy(source.port, "waits.bpmn", TIMER_BPMN);
    pair.attach();

    let writers = Writers::start(
        1,
        source.port,
        "waits",
        Duration::from_millis(20),
        &Pace::new(),
    );
    // Long enough for the first timers to fire on the source.
    std::thread::sleep(Duration::from_millis(3000));
    let (code, _, err) = pair.go_live(&[]);
    let acked = writers.stop();
    assert_eq!(code, 0, "{err}");

    let leader = Node::boot(&pair.standby_dir(), &[WHOLE_JOURNAL]);
    until(
        "every acknowledged instance completes on the new leader",
        || {
            let completed = serde_json::json!({ "state": "COMPLETED" });
            let completed = search_instances(leader.port, &completed, PAGE).keys;
            let completed = BTreeSet::from_iter(completed);
            acked.is_subset(&completed)
        },
    );
    drop(leader);
    let fence = match pair.record(&pair.standby_dir()) {
        Some(Record::Leading { ticket, .. }) => ticket.position as usize,
        other => panic!("{other:?}"),
    };
    let events = whole_journal(&pair.standby_dir());
    let mut fired = Vec::new();
    let mut before = 0;
    for (i, e) in events.iter().enumerate() {
        if let Event::TimerTriggered {
            timer_key,
            instance_key,
            ..
        } = e
        {
            fired.push((timer_key.to_string(), instance_key.to_string()));
            before += usize::from(i < fence);
        }
    }
    assert!(before > 0 && before < fired.len(), "timers on both sides");
    one_each("fired timer", &fired, &acked);
}
