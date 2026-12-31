//! Measures the write pause of a planned go-live (#4537, ADR 0074).
//!
//! The pause runs from the source's drain to the new leader's first accepted
//! write, with `standby go-live --serve` and clients that write throughout.
//! By default the data is small, and the test checks the measurement. To
//! measure a real one, use a release build and a disk with room for three
//! times the data:
//!
//! ```text
//! TMPDIR=<large disk> NANOBPMN_WRITE_PAUSE_BYTES=9500000000 \
//!   cargo test --release --test standby_go_live_e2e write_pause -- --nocapture
//! ```
//!
//! `NANOBPMN_WRITE_PAUSE_DIR` uses an existing single-node data directory as
//! the source. Give it a copy: the go-live fences it. Both together fill that
//! directory up to the size first. In both cases the pause must meet the
//! ADR's target, and the base copy may take four hours, or
//! `NANOBPMN_MANUAL_ATTACH_SECS`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::bounded_command::COMMAND_BUDGET;
use crate::ports;
use crate::server_guard::ServerGuard;
use crate::standby_go_live::harness::*;

/// The ADR's target for the whole pause, on at least 9 GB.
const TARGET: Duration = Duration::from_secs(10);
/// Every how many generated instances one stays active.
const ACTIVE_EVERY: u64 = 20;
/// The process and the job type of [`FIXTURE_BPMN`]. An existing directory
/// may have lost `demo`, and may hold other jobs, which stay untouched.
const PROCESS: &str = "write-pause";
const JOB_TYPE: &str = "write-pause-work";

const FIXTURE_BPMN: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="write-pause" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="work" />
    <bpmn:serviceTask id="work"><bpmn:extensionElements><zeebe:taskDefinition type="write-pause-work" /></bpmn:extensionElements><bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing></bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="work" targetRef="end" />
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
  <bpmndi:BPMNDiagram id="dg"><bpmndi:BPMNPlane id="pl" bpmnElement="write-pause">
    <bpmndi:BPMNShape id="s1" bpmnElement="start"><dc:Bounds x="100" y="122" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s2" bpmnElement="work"><dc:Bounds x="190" y="100" width="100" height="80" /></bpmndi:BPMNShape>
    <bpmndi:BPMNShape id="s3" bpmnElement="end"><dc:Bounds x="344" y="122" width="36" height="36" /></bpmndi:BPMNShape>
    <bpmndi:BPMNEdge id="e1" bpmnElement="f1"><di:waypoint x="136" y="140" /><di:waypoint x="190" y="140" /></bpmndi:BPMNEdge>
    <bpmndi:BPMNEdge id="e2" bpmnElement="f2"><di:waypoint x="290" y="140" /><di:waypoint x="344" y="140" /></bpmndi:BPMNEdge>
  </bpmndi:BPMNPlane></bpmndi:BPMNDiagram>
</bpmn:definitions>"#;

fn dir_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_bytes(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

/// A JSON string of `len` characters that compresses badly, as real data does.
fn payload(seed: u64, len: usize) -> String {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            char::from(b'a' + (x % 26) as u8)
        })
        .collect()
}

/// Waits until the read model shows instance `key`, and so all before it.
fn projected(port: u16, key: &str) {
    let path = format!("/v2/process-instances/{key}");
    until("the read model shows a created instance", || {
        request(port, "GET", &path, "").is_some_and(|(status, _)| status == 200)
    });
}

/// Creates instances with history, most of them completed, until `dir` holds
/// `bytes`.
fn fill(port: u16, dir: &Path, bytes: u64) {
    let next = AtomicU64::new(1);
    let full = AtomicBool::new(dir_bytes(dir) >= bytes);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !full.load(Ordering::Relaxed) {
                    let n = next.fetch_add(1, Ordering::Relaxed);
                    let body = format!(
                        r#"{{"processDefinitionId":"{PROCESS}","variables":{{"n":{n},"data":"{}"}}}}"#,
                        payload(n, 8000)
                    );
                    let mut raw = String::new();
                    // The server sheds load it cannot keep up with: try again.
                    until("the source accepts a create", || {
                        let created = request(port, "POST", "/v2/process-instances", &body);
                        created.is_some_and(|(status, text)| {
                            raw = text;
                            status == 200
                        })
                    });
                    if n.is_multiple_of(500) {
                        // Do not run ahead of the read model without bound.
                        projected(port, json(&raw)["processInstanceKey"].as_str().unwrap());
                    }
                    if !n.is_multiple_of(ACTIVE_EVERY) {
                        for (job, _) in activate_of(port, PROCESS, JOB_TYPE, 1, 600_000) {
                            assert_eq!(complete(port, &job), Some(204));
                        }
                    }
                    if n.is_multiple_of(2000) {
                        let size = dir_bytes(dir);
                        println!("generated {n} instances, {size} bytes");
                        full.store(size >= bytes, Ordering::Relaxed);
                    }
                }
            });
        }
    });
}

/// When `log` first held a line with `text`, and that line.
fn seen(log: &Log, text: &str) -> Option<(Instant, String)> {
    let log = log.lock().unwrap();
    log.iter().find(|(_, line)| line.contains(text)).cloned()
}

#[test]
fn write_pause_of_a_go_live() {
    let bytes = std::env::var("NANOBPMN_WRITE_PAUSE_BYTES")
        .ok()
        .map(|v| v.parse::<u64>().expect("a number of bytes"));
    let given = std::env::var_os("NANOBPMN_WRITE_PAUSE_DIR").map(PathBuf::from);
    let measured = bytes.is_some() || given.is_some();
    let pair = Pair::new("write-pause");
    let dir = given.unwrap_or_else(|| pair.source_dir());
    let mut source = pair.source_on(&dir, &[]);
    deploy(source.port, "write-pause.bpmn", FIXTURE_BPMN);
    if let Some(bytes) = bytes {
        fill(source.port, &dir, bytes);
    } else {
        for _ in 0..20 {
            create_of(source.port, PROCESS).expect("a create");
        }
    }
    let last = create_of(source.port, PROCESS).expect("a create");
    projected(source.port, &last);
    let size = dir_bytes(&dir);
    let attaching = Instant::now();
    pair.attach_within(if measured {
        MANUAL_ATTACH.get()
    } else {
        COMMAND_BUDGET
    });
    let attached = attaching.elapsed();
    let copied =
        nano_server_storage::basecopy::latest_snapshot_covered(&pair.standby_dir()).unwrap();

    // Clients that write to the source until the pause: as fast as they can
    // for a real measurement, otherwise at the standby's pace (#4755).
    let stop = Arc::new(AtomicBool::new(false));
    let pace = Pace::new();
    if !measured {
        pace.limit();
    }
    let writers: Vec<_> = (0..2)
        .map(|_| {
            let (port, stop, pace) = (source.port, Arc::clone(&stop), Arc::clone(&pace));
            std::thread::spawn(move || {
                let mut keys = BTreeSet::new();
                // When the last accepted write was sent: it committed before
                // the drain, so the pause began after it (#4537).
                let mut last_sent = None;
                while !stop.load(Ordering::Relaxed) {
                    let sent = Instant::now();
                    if pace.admits()
                        && let Some(key) = create_of(port, PROCESS)
                    {
                        keys.insert(key);
                        last_sent = Some(sent);
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                (keys, last_sent)
            })
        })
        .collect();

    let [port] = ports::reserve_ports::<1>();
    let port_env = port.to_string();
    let args = ["--new-leader", LEADER, "--serve"];
    let env = [
        ("PORT", port_env.as_str()),
        ("NANOBPMN_HISTORY_RESERVE_MB", "0"),
        ("NO_COLOR", "1"),
    ];
    let mut leader = ServerGuard::new(
        pair.command("go-live", &args, &env)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let (log, ports) = watch(&mut leader);
    // The budget is for one round, not for the whole go-live: how many rounds
    // it takes, and how long each is, depends on the machine.
    let (mut rounds, mut progressed) = (0, Instant::now());
    while seen(&log, "STANDBY_LEADING").is_none() {
        assert!(leader.exited().is_none(), "the go-live failed");
        let now = {
            let log = log.lock().unwrap();
            log.iter().filter(|(_, l)| l.starts_with(ROUND)).count()
        };
        if now > rounds {
            (rounds, progressed) = (now, Instant::now());
            if !measured {
                pace.round();
            }
        }
        assert!(
            measured || progressed.elapsed() < BUDGET,
            "no go-live: no progress since round {rounds}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // Its own clock: the checkpoint before the drain may take long on real data.
    let led = Instant::now();
    let first = loop {
        if let Some(key) = create_of(port, PROCESS) {
            break key;
        }
        assert!(leader.exited().is_none(), "the new leader stopped");
        assert!(led.elapsed() < BUDGET, "no write accepted");
        std::thread::sleep(Duration::from_millis(5));
    };
    let accepted = Instant::now();
    // The new leader replayed only what came after a checkpoint of its own.
    let covered = nano_server_storage::basecopy::latest_snapshot_covered(&pair.standby_dir());
    assert!(covered.unwrap() > copied, "the standby wrote no snapshot");
    stop.store(true, Ordering::Relaxed);
    let mut acked = BTreeSet::from([first]);
    let mut last_sent: Option<Instant> = None;
    for w in writers {
        let (keys, sent) = w.join().unwrap();
        acked.extend(keys);
        last_sent = last_sent.max(sent);
    }
    source.restarted();
    is_fenced(source.port);
    assert_eq!(ports.recv_timeout(BUDGET).unwrap(), port);

    // The source reports its own pause when it writes the fence.
    // The watcher threads may not have stored a line yet: wait for each.
    let at_line = |log: &Log, text: &str| {
        let started = Instant::now();
        loop {
            if let Some(found) = seen(log, text) {
                break found;
            }
            assert!(started.elapsed() < BUDGET, "no {text}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    let (fenced, line) = at_line(&source.log, "paused_ms=");
    let paused = line.split("paused_ms=").nth(1).unwrap();
    let paused = paused.split_whitespace().next().unwrap();
    // It is cut to whole milliseconds: count the started one too.
    let paused = Duration::from_millis(paused.parse::<u64>().unwrap() + 1);
    // `fenced` is when the watcher read the line, so `fenced - paused` can be
    // late by a reader delay. Take the start from the client side instead: the
    // last accepted write was sent before the drain, so counting from it never
    // undercounts the pause.
    let began = last_sent.expect("a client write was accepted before the pause");
    let at = |text: &str| at_line(&log, text).0;
    let (drained, leading) = (at("STANDBY_DRAINED"), at("STANDBY_LEADING"));
    let listening = at("LISTENING_PORT=");
    let restarted = at_line(&source.log, "STANDBY_FENCED").0;
    let total = accepted - began;
    // Lines of one process only: two pipes are not read in a fixed order, so a
    // part that spans both can be off by a scheduling delay (it is never < 0).
    assert!(drained <= leading && leading <= listening);
    println!("data directory:                    {size} bytes (attached in {attached:.1?})");
    println!("source: drain and digest           {:.3?}", drained - began);
    println!(
        "standby: last round and digest     {:.3?}",
        fenced - drained
    );
    println!(
        "standby: fence proof and lead      {:.3?}",
        leading - fenced
    );
    println!(
        "new leader: start                  {:.3?}",
        listening - leading
    );
    println!(
        "new leader: first accepted write   {:.3?}",
        accepted - listening
    );
    println!(
        "source: restart as a fenced node   {:.3?}",
        restarted - fenced
    );
    println!("TOTAL source's own pause           {paused:.3?}");
    println!("TOTAL pause to the first write     {total:.3?}");
    if measured {
        for (_, line) in log.lock().unwrap().iter() {
            if !line.starts_with("STANDBY_LAG") {
                println!("  | {line}");
            }
        }
    }

    // Nothing acknowledged was lost on the way.
    for key in &acked {
        let path = format!("/v2/process-instances/{key}");
        until("the new leader finds every acknowledged instance", || {
            request(port, "GET", &path, "").is_some_and(|(status, _)| status == 200)
        });
    }
    if measured {
        assert!(total < TARGET, "the write pause is {total:.3?}");
    }
}
