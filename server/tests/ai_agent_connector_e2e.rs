//! The real Camunda AI Agent connector against ad-hoc script tools on RF3
//! (#3388, follow-up of #3177).
//!
//! Runs a 3-node, RF=3 Raft cluster of this build, the Camunda connector
//! runtime (the AI Agent job worker, `io.camunda.agenticai:aiagent-job-worker:1`)
//! and a scripted stub of the OpenAI Chat Completions API
//! (`support/stub_openai.rs`) in place of a real model. The connector's
//! OpenAI-compatible provider is pointed at the stub with a dummy API key.
//!
//! The fixture process is an AI Agent ad-hoc sub-process with three inline-FEEL
//! script-task tools (#2906): `Sum`, `Product`, and `Remember`, which also
//! writes the scoped variable `remembered`. Instances are spread over every
//! partition. Every conversation follows the stub's script (call `Sum`, then
//! `Product` + `Remember` in parallel, then answer), and the harness asserts on
//! nano's side: every instance completes, the activated tool elements match the
//! script, the tool results the stub received are the script outputs, and the
//! final variables are right. A second case restarts a member that leads no
//! partition while every agent loop is held mid-flight.
//!
//! What it proves is nano's half of the contract, not model quality: the
//! connector's job and ad-hoc calls, tool activation, results returned to the
//! agent loop, scope variables, and completion across partitions.
//!
//! The non-ignored tests pin the stub's script. The cluster scenarios are
//! ignored by default (they need the connector runtime). Run them through
//! `scripts/ai-agent-connector-harness.sh run`, which pins the runtime image
//! (nightly workflow `ai-agent-connector-nightly.yml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover non-#[test] \
helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/stub_openai.rs"]
mod stub_openai;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use stub_openai::{Case, Step, StubModel};

const NODES: usize = 3;
const PARTITIONS: u64 = 3;
const PROCESS: &str = "ai_agent_script_tools";
/// The AI Agent connector's job worker type (connectors 8.8+).
const AGENT_JOB_TYPE: &str = "io.camunda.agenticai:aiagent-job-worker:1";
/// Environment variable naming the pinned connector runtime image
/// (set by `scripts/ai-agent-connector-harness.sh`, the one place it is pinned).
const IMAGE_ENV: &str = "NANO_CONNECTORS_IMAGE";

// ---------------------------------------------------------------------------
// The stub's script (runs in the normal suite).
// ---------------------------------------------------------------------------

fn case() -> Case {
    Case {
        tag: "c0".into(),
        a: 3,
        b: 5,
        note: "kept".into(),
    }
}

fn tools() -> Value {
    json!(
        stub_openai::TOOLS
            .iter()
            .map(|t| json!({"type": "function", "function": {"name": t, "parameters": {}}}))
            .collect::<Vec<_>>()
    )
}

fn call(id: &str, name: &str) -> Value {
    json!({"id": id, "type": "function", "function": {"name": name, "arguments": "{}"}})
}

#[test]
fn stub_script_runs_sum_then_product_and_remember_then_answers() {
    let c = case();
    let user = json!({"role": "user", "content": c.prompt()});
    let turn1 = json!({"messages": [user.clone()], "tools": tools()});
    let d = stub_openai::decide(&turn1).unwrap();
    assert_eq!(
        d.step,
        Step::Call(vec![(
            "c0-sum".into(),
            "Sum".into(),
            json!({"a": 3, "b": 5})
        )])
    );

    let turn2 = json!({"messages": [
        user.clone(),
        {"role": "assistant", "tool_calls": [call("c0-sum", "Sum")]},
        {"role": "tool", "tool_call_id": "c0-sum", "content": "8"},
    ], "tools": tools()});
    let d = stub_openai::decide(&turn2).unwrap();
    assert!(d.step.is_parallel(), "{:?}", d.step);

    // Results arrive serialised (a JSON string) or as text parts.
    let turn3 = json!({"messages": [
        user,
        {"role": "assistant", "tool_calls": [call("c0-sum", "Sum")]},
        {"role": "tool", "tool_call_id": "c0-sum", "content": "8"},
        {"role": "assistant", "tool_calls": [call("c0-product", "Product"), call("c0-remember", "Remember")]},
        {"role": "tool", "tool_call_id": "c0-product", "content": [{"type": "text", "text": "15.0"}]},
        {"role": "tool", "tool_call_id": "c0-remember", "content": "\"kept\""},
    ], "tools": tools()});
    let d = stub_openai::decide(&turn3).unwrap();
    assert_eq!(d.step, Step::Answer(c.answer()));
    assert_eq!(d.results.len(), 3);
}

#[test]
fn stub_script_rejects_wrong_results_missing_tools_and_foreign_prompts() {
    let c = case();
    let user = json!({"role": "user", "content": c.prompt()});
    let wrong = json!({"messages": [
        user.clone(),
        {"role": "assistant", "tool_calls": [call("c0-sum", "Sum")]},
        {"role": "tool", "tool_call_id": "c0-sum", "content": "9"},
    ], "tools": tools()});
    let err = stub_openai::decide(&wrong).unwrap_err();
    assert!(err.contains("returned 9"), "{err}");

    let no_tools = json!({"messages": [user.clone()], "tools": []});
    assert!(
        stub_openai::decide(&no_tools)
            .unwrap_err()
            .contains("not offered")
    );

    let foreign = json!({"messages": [{"role": "user", "content": "hi"}], "tools": tools()});
    assert!(stub_openai::decide(&foreign).is_err());

    // A result out of script order (Product before Sum) fits no step.
    let skipped = json!({"messages": [
        user,
        {"role": "assistant", "tool_calls": [call("c0-product", "Product")]},
        {"role": "tool", "tool_call_id": "c0-product", "content": "15"},
    ], "tools": tools()});
    assert!(
        stub_openai::decide(&skipped)
            .unwrap_err()
            .contains("fit no step")
    );
}

/// The history is validated in order: results must follow their calls, `Sum`
/// is answered before the parallel turn, and the parallel results may come in
/// either order.
#[test]
fn stub_script_validates_history_chronologically() {
    let c = case();
    let user = json!({"role": "user", "content": c.prompt()});
    let msgs = |rest: Vec<Value>| {
        let mut m = vec![user.clone()];
        m.extend(rest);
        json!({"messages": m, "tools": tools()})
    };
    let sum_call = json!({"role": "assistant", "tool_calls": [call("c0-sum", "Sum")]});
    let par_call = json!({"role": "assistant", "tool_calls": [call("c0-product", "Product"), call("c0-remember", "Remember")]});
    let sum_res = json!({"role": "tool", "tool_call_id": "c0-sum", "content": "8"});
    let prod_res = json!({"role": "tool", "tool_call_id": "c0-product", "content": "15"});
    let rem_res = json!({"role": "tool", "tool_call_id": "c0-remember", "content": "kept"});

    // Parallel results in either order are fine.
    let swapped = msgs(vec![
        sum_call.clone(),
        sum_res.clone(),
        par_call.clone(),
        rem_res.clone(),
        prod_res.clone(),
    ]);
    assert_eq!(
        stub_openai::decide(&swapped).unwrap().step,
        Step::Answer(c.answer())
    );

    // Every result before its call.
    let results_first = msgs(vec![
        sum_res.clone(),
        prod_res.clone(),
        rem_res.clone(),
        sum_call.clone(),
        par_call.clone(),
    ]);
    let err = stub_openai::decide(&results_first).unwrap_err();
    assert!(err.contains("not issued earlier"), "{err}");

    // The parallel turn issued before Sum was answered.
    let early_turn = msgs(vec![
        sum_call.clone(),
        par_call.clone(),
        sum_res.clone(),
        prod_res.clone(),
        rem_res.clone(),
    ]);
    let err = stub_openai::decide(&early_turn).unwrap_err();
    assert!(err.contains("assistant turn before results"), "{err}");

    // A request with a call left unanswered.
    let dangling = msgs(vec![sum_call, sum_res, par_call, prod_res]);
    let err = stub_openai::decide(&dangling).unwrap_err();
    assert!(err.contains("unanswered"), "{err}");
}

/// A late, older turn (fewer results) never overwrites results verified by a
/// newer turn: the stub accumulates them per case.
#[test]
fn stub_server_accumulates_verified_results_across_out_of_order_turns() {
    let stub = StubModel::start();
    let user = json!({"role": "user", "content": case().prompt()});
    let full = json!({"messages": [
        user.clone(),
        {"role": "assistant", "tool_calls": [call("c0-sum", "Sum")]},
        {"role": "tool", "tool_call_id": "c0-sum", "content": "8"},
        {"role": "assistant", "tool_calls": [call("c0-product", "Product"), call("c0-remember", "Remember")]},
        {"role": "tool", "tool_call_id": "c0-product", "content": "15"},
        {"role": "tool", "tool_call_id": "c0-remember", "content": "kept"},
    ], "tools": tools()});
    let first = json!({"messages": [user], "tools": tools()});
    for body in [full, first] {
        let (status, resp) = request(
            stub.port,
            "POST",
            "/v1/chat/completions",
            Some(&body.to_string()),
        )
        .unwrap();
        assert_eq!(status, 200, "{resp}");
    }
    stub.observed(|o| {
        assert!(o.errors.is_empty(), "{:?}", o.errors);
        assert_eq!(
            o.results["c0"].keys().collect::<Vec<_>>(),
            vec!["Product", "Remember", "Sum"]
        );
    });
}

/// The stub over HTTP: a scripted turn answers 200 with tool calls, an
/// unexpected path answers 500 and is recorded.
#[test]
fn stub_server_answers_the_script_and_records_unexpected_requests() {
    let stub = StubModel::start();
    let body =
        json!({"messages": [{"role": "user", "content": case().prompt()}], "tools": tools()})
            .to_string();
    let (status, resp) = request(stub.port, "POST", "/v1/chat/completions", Some(&body)).unwrap();
    assert_eq!(status, 200, "{resp}");
    let v: Value = serde_json::from_str(&resp).unwrap();
    assert_eq!(v["choices"][0]["finish_reason"], "tool_calls");
    assert_eq!(
        v["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
        "Sum"
    );
    let (status, _) = request(stub.port, "GET", "/v1/models", None).unwrap();
    assert_eq!(status, 500);
    stub.observed(|o| {
        assert_eq!(o.requests, 1);
        assert_eq!(o.errors.len(), 1, "{:?}", o.errors);
        assert_eq!(o.calls["c0"], vec!["Sum".to_string()]);
    });
}

// ---------------------------------------------------------------------------
// The fixture process.
// ---------------------------------------------------------------------------

/// The AI Agent ad-hoc sub-process with three inline-FEEL script tools, its
/// OpenAI-compatible provider pointed at `endpoint`, with DI.
fn agent_bpmn(endpoint: &str) -> String {
    let id = PROCESS;
    let job = AGENT_JOB_TYPE;
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI" xmlns:dc="http://www.omg.org/spec/DD/20100524/DC" xmlns:di="http://www.omg.org/spec/DD/20100524/DI" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="defs-{id}" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="{id}" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:adHocSubProcess id="AI_Agent" name="AI Agent" zeebe:modelerTemplate="io.camunda.connectors.agenticai.aiagent.jobworker.v1" zeebe:modelerTemplateVersion="7">
      <bpmn:extensionElements>
        <zeebe:adHoc outputCollection="toolCallResults" outputElement="={{id: toolCall._meta.id, name: toolCall._meta.name, content: toolCallResult}}" />
        <zeebe:taskDefinition type="{job}" retries="3" />
        <zeebe:ioMapping>
          <zeebe:input source="openaiCompatible" target="provider.type" />
          <zeebe:input source="{endpoint}" target="provider.openaiCompatible.endpoint" />
          <zeebe:input source="stub-api-key" target="provider.openaiCompatible.authentication.apiKey" />
          <zeebe:input source="stub-model" target="provider.openaiCompatible.model.model" />
          <zeebe:input source="You call the tools you are told to call." target="data.systemPrompt.prompt" />
          <zeebe:input source="=prompt" target="data.userPrompt.prompt" />
          <zeebe:input source="=agent.context" target="agentContext" />
          <zeebe:input source="in-process" target="data.memory.storage.type" />
          <zeebe:input source="=20" target="data.memory.contextWindowSize" />
          <zeebe:input source="=10" target="data.limits.maxModelCalls" />
          <zeebe:input source="WAIT_FOR_TOOL_CALL_RESULTS" target="data.events.behavior" />
          <zeebe:input source="text" target="data.response.format.type" />
          <zeebe:input source="=false" target="data.response.format.parseJson" />
          <zeebe:input source="=false" target="data.response.includeAssistantMessage" />
          <zeebe:input source="=true" target="data.response.includeAgentContext" />
          <zeebe:input target="agent" />
          <zeebe:output source="=agent" target="agent" />
        </zeebe:ioMapping>
        <zeebe:taskHeaders>
          <zeebe:header key="elementTemplateVersion" value="7" />
          <zeebe:header key="elementTemplateId" value="io.camunda.connectors.agenticai.aiagent.jobworker.v1" />
          <zeebe:header key="retryBackoff" value="PT0S" />
        </zeebe:taskHeaders>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming>
      <bpmn:outgoing>f2</bpmn:outgoing>
      <bpmn:scriptTask id="Sum" name="Sum">
        <bpmn:documentation>Adds two numbers.</bpmn:documentation>
        <bpmn:extensionElements>
          <zeebe:script expression="=fromAi(toolCall.a, &#34;The first number.&#34;, &#34;number&#34;) + fromAi(toolCall.b, &#34;The second number.&#34;, &#34;number&#34;)" resultVariable="toolCallResult" />
        </bpmn:extensionElements>
      </bpmn:scriptTask>
      <bpmn:scriptTask id="Product" name="Product">
        <bpmn:documentation>Multiplies two numbers.</bpmn:documentation>
        <bpmn:extensionElements>
          <zeebe:script expression="=inputA * inputB" resultVariable="toolCallResult" />
          <zeebe:ioMapping>
            <zeebe:input source="=fromAi(toolCall.a, &#34;The first number.&#34;, &#34;number&#34;)" target="inputA" />
            <zeebe:input source="=fromAi(toolCall.b, &#34;The second number.&#34;, &#34;number&#34;)" target="inputB" />
          </zeebe:ioMapping>
        </bpmn:extensionElements>
      </bpmn:scriptTask>
      <bpmn:scriptTask id="Remember" name="Remember">
        <bpmn:documentation>Remembers a note in the process.</bpmn:documentation>
        <bpmn:extensionElements>
          <zeebe:script expression="=fromAi(toolCall.note, &#34;The note to remember.&#34;, &#34;string&#34;)" resultVariable="toolCallResult" />
          <zeebe:ioMapping>
            <zeebe:output source="=toolCallResult" target="toolCallResult" />
            <zeebe:output source="=toolCallResult" target="remembered" />
          </zeebe:ioMapping>
        </bpmn:extensionElements>
      </bpmn:scriptTask>
    </bpmn:adHocSubProcess>
    <bpmn:endEvent id="end"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="AI_Agent" />
    <bpmn:sequenceFlow id="f2" sourceRef="AI_Agent" targetRef="end" />
  </bpmn:process>
  <bpmndi:BPMNDiagram id="d-{id}">
    <bpmndi:BPMNPlane id="pl-{id}" bpmnElement="{id}">
      <bpmndi:BPMNShape id="start_di" bpmnElement="start"><dc:Bounds x="100" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="AI_Agent_di" bpmnElement="AI_Agent" isExpanded="true"><dc:Bounds x="200" y="100" width="440" height="200" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Sum_di" bpmnElement="Sum"><dc:Bounds x="230" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Product_di" bpmnElement="Product"><dc:Bounds x="370" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="Remember_di" bpmnElement="Remember"><dc:Bounds x="510" y="160" width="100" height="80" /></bpmndi:BPMNShape>
      <bpmndi:BPMNShape id="end_di" bpmnElement="end"><dc:Bounds x="710" y="182" width="36" height="36" /></bpmndi:BPMNShape>
      <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="136" y="200" /><di:waypoint x="200" y="200" /></bpmndi:BPMNEdge>
      <bpmndi:BPMNEdge id="f2_di" bpmnElement="f2"><di:waypoint x="640" y="200" /><di:waypoint x="710" y="200" /></bpmndi:BPMNEdge>
    </bpmndi:BPMNPlane>
  </bpmndi:BPMNDiagram>
</bpmn:definitions>"#
    )
}

/// The fixture parses and deploys on this build's engine (normal suite), so a
/// nightly failure is never a malformed fixture.
#[test]
fn fixture_deploys_with_three_script_tools() {
    let xml = agent_bpmn("http://localhost:1/v1");
    let defs = nanobpmn_engine_core::bpmn::parse_bpmn(&xml).expect("fixture parses");
    let dump = format!("{defs:?}");
    for tool in stub_openai::TOOLS {
        assert!(dump.contains(&format!("\"{tool}\"")), "tool {tool} kept");
    }
}

// ---------------------------------------------------------------------------
// The cluster, the connector runtime and the scenarios (ignored).
// ---------------------------------------------------------------------------

fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(15))).ok()?;
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).ok()?;
    let raw = String::from_utf8_lossy(&raw);
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b.to_string())?;
    Some((status, body))
}

struct Cluster {
    root: PathBuf,
    nodes: String,
    ports: [u16; NODES],
    children: Vec<Option<Child>>,
    boots: Vec<usize>,
    /// The connector runtime's container name and its `docker run` process.
    connector: Option<(String, Child)>,
}

impl Cluster {
    fn new(name: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::var("NANO_CONNECTOR_SCRATCH")
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir())
            .join(format!(
                "nano-ai-agent-{name}-{}-{nanos}",
                std::process::id()
            ));
        std::fs::create_dir_all(&root).unwrap();
        let ports = ports::reserve_node_ports::<NODES>();
        let nodes = ports
            .iter()
            .map(|p| format!("http://127.0.0.1:{p}"))
            .collect::<Vec<_>>()
            .join(",");
        eprintln!("[ai-agent] scratch {}", root.display());
        Self {
            root,
            nodes,
            ports,
            children: (0..NODES).map(|_| None).collect(),
            boots: vec![0; NODES],
            connector: None,
        }
    }

    fn start(&mut self, id: usize) {
        assert!(self.children[id].is_none(), "node {id} already running");
        let data = self.root.join(format!("node{id}"));
        std::fs::create_dir_all(&data).unwrap();
        let log = self
            .root
            .join(format!("node{id}-boot{}.log", self.boots[id]));
        self.boots[id] += 1;
        let file = std::fs::File::create(&log).unwrap();
        let child = common::server_command()
            .env("NANOBPMN_DATA_DIR", &data)
            .env("NANOBPMN_NODES", &self.nodes)
            .env("NANOBPMN_CLUSTER_SECRET", "e2e-cluster-secret")
            .env("NANOBPMN_CLUSTER_TLS", "off")
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPMN_RF", NODES.to_string())
            .env("NANOBPMN_PARTITIONS", PARTITIONS.to_string())
            .env("NANOBPMN_RAFT", "1")
            .env("PORT", self.ports[id].to_string())
            // All members share one disk on a runner (see upgrade_e2e.rs,
            // #3592): admission control is not what this harness tests.
            .env("NANOBPMN_TIER1", "0")
            .stdout(file.try_clone().unwrap())
            .stderr(file)
            .spawn()
            .expect("spawn server");
        eprintln!("[ai-agent] node {id} started (log {})", log.display());
        self.children[id] = Some(child);
    }

    fn kill(&mut self, id: usize) {
        if let Some(mut child) = self.children[id].take() {
            #[cfg(unix)]
            // SAFETY: children are process-group leaders (common::server_command).
            unsafe {
                libc::kill(-(child.id() as i32), libc::SIGKILL);
            }
            #[cfg(not(unix))]
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn running(&mut self, id: usize) -> bool {
        self.children[id]
            .as_mut()
            .is_some_and(|c| c.try_wait().unwrap().is_none())
    }

    /// Every node log and the connector runtime's log, for a failure.
    fn logs(&self) -> String {
        let mut out = String::new();
        let mut files: Vec<_> = std::fs::read_dir(&self.root)
            .map(|d| d.flatten().map(|e| e.path()).collect())
            .unwrap_or_default();
        files.sort();
        for f in files
            .iter()
            .filter(|f| f.extension().is_some_and(|e| e == "log"))
        {
            let text = std::fs::read_to_string(f).unwrap_or_default();
            let start = text.len().saturating_sub(6_000);
            let start = (start..text.len())
                .find(|&i| text.is_char_boundary(i))
                .unwrap_or(text.len());
            out.push_str(&format!(
                "===== {} =====\n{}\n",
                f.display(),
                &text[start..]
            ));
        }
        out
    }

    /// Per partition, the member leading it (-1 if unknown), as seen by `id`.
    fn leaders(&self, id: usize) -> Option<Vec<i128>> {
        let (200, body) = request(self.ports[id], "GET", "/debug/raft", None)? else {
            return None;
        };
        let mut out = vec![-1i128; PARTITIONS as usize];
        for line in body.lines() {
            let field = |k: &str| {
                line.split_whitespace()
                    .find_map(|kv| kv.strip_prefix(k)?.strip_prefix('='))
                    .and_then(|v| v.parse::<i128>().ok())
            };
            if let (Some(p), Some(leader)) = (field("partition"), field("leader"))
                && let Some(slot) = usize::try_from(p).ok().and_then(|p| out.get_mut(p))
            {
                *slot = leader;
            }
        }
        Some(out)
    }

    /// Starts the pinned connector runtime against node `via`, in host
    /// networking so it reaches the cluster and the stub on localhost.
    fn start_connector(&mut self, via: usize) {
        let image = std::env::var(IMAGE_ENV).unwrap_or_else(|_| {
            panic!("{IMAGE_ENV} must name the pinned connector runtime image (run via scripts/ai-agent-connector-harness.sh)")
        });
        let name = format!(
            "nano-ai-agent-{}-{}",
            std::process::id(),
            self.root
                .file_name()
                .unwrap()
                .to_string_lossy()
                .rsplit('-')
                .next()
                .unwrap()
        );
        let [http, mgmt] = ports::reserve_ports::<2>();
        let rest = format!("http://127.0.0.1:{}", self.ports[via]);
        let log = self.root.join("connector-runtime.log");
        let file = std::fs::File::create(&log).unwrap();
        let env = [
            ("CAMUNDA_CLIENT_MODE", "self-managed".to_string()),
            ("CAMUNDA_CLIENT_AUTH_METHOD", "none".to_string()),
            ("CAMUNDA_CLIENT_REST_ADDRESS", rest.clone()),
            ("CAMUNDA_CLIENT_GRPC_ADDRESS", rest),
            ("CAMUNDA_CLIENT_PREFER_REST_OVER_GRPC", "true".to_string()),
            (
                "CAMUNDA_CLIENT_WORKER_DEFAULTS_STREAM_ENABLED",
                "false".to_string(),
            ),
            ("CAMUNDA_CONNECTOR_POLLING_ENABLED", "false".to_string()),
            ("CAMUNDA_CONNECTOR_WEBHOOK_ENABLED", "false".to_string()),
            ("SERVER_PORT", http.to_string()),
            ("MANAGEMENT_SERVER_PORT", mgmt.to_string()),
        ];
        let mut cmd = Command::new("docker");
        cmd.args(["run", "--rm", "--network", "host", "--name", &name]);
        for (k, v) in &env {
            cmd.arg("-e").arg(format!("{k}={v}"));
        }
        cmd.arg(&image)
            .stdin(Stdio::null())
            .stdout(file.try_clone().unwrap())
            .stderr(file);
        let child = cmd
            .spawn()
            .expect("spawn the connector runtime (docker run)");
        eprintln!(
            "[ai-agent] connector runtime {image} -> node {via} (container {name}, log {})",
            log.display()
        );
        self.connector = Some((name, child));
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if let Some((name, mut child)) = self.connector.take() {
            let _ = Command::new("docker")
                .args(["rm", "-f", &name])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
            let _ = child.kill();
            let _ = child.wait();
        }
        for id in 0..NODES {
            self.kill(id);
        }
        if !std::thread::panicking() && std::env::var_os("NANO_CONNECTOR_KEEP").is_none() {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }
}

fn wait_for(what: &str, limit: Duration, mut f: impl FnMut() -> bool, c: &Cluster) {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    panic!("timed out waiting for {what}\n{}", c.logs());
}

fn wait_ready(c: &Cluster, id: usize) {
    wait_for(
        &format!("node {id} ready"),
        Duration::from_secs(90),
        || {
            matches!(
                request(c.ports[id], "GET", "/v2/topology", None),
                Some((200, _))
            )
        },
        c,
    );
}

fn wait_all_partitions_led(c: &Cluster) {
    wait_for(
        "every member to see a leader on every partition",
        Duration::from_secs(90),
        || (0..NODES).all(|j| c.leaders(j).is_some_and(|l| l.iter().all(|&x| x >= 0))),
        c,
    );
}

fn boot(name: &str) -> Cluster {
    let mut c = Cluster::new(name);
    for id in 0..NODES {
        c.start(id);
    }
    for id in 0..NODES {
        wait_ready(&c, id);
    }
    wait_all_partitions_led(&c);
    c
}

fn deploy(c: &Cluster, via: usize, xml: &str) {
    let boundary = "nano-ai-agent-boundary";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"resources\"; \
         filename=\"{PROCESS}.bpmn\"\r\nContent-Type: application/xml\r\n\r\n{xml}\r\n--{boundary}--\r\n"
    );
    wait_for(
        "the fixture deployment",
        Duration::from_secs(90),
        || {
            let Ok(mut s) = TcpStream::connect(("127.0.0.1", c.ports[via])) else {
                return false;
            };
            let _ = s.set_read_timeout(Some(Duration::from_secs(15)));
            let req = format!(
                "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
                 Content-Type: multipart/form-data; boundary={boundary}\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            if s.write_all(req.as_bytes()).is_err() {
                return false;
            }
            let mut raw = String::new();
            let _ = s.read_to_string(&mut raw);
            raw.starts_with("HTTP/1.1 200")
        },
        c,
    );
}

/// Starts instances (one case each) through `via` until at least `min` exist
/// and every partition holds one. Returns `(processInstanceKey, case)`.
fn start_cases(c: &Cluster, via: usize, prefix: &str, min: usize) -> Vec<(String, Case)> {
    let mut out = Vec::new();
    let mut landed = vec![0usize; PARTITIONS as usize];
    while out.len() < min || landed.contains(&0) {
        assert!(
            out.len() < 20 * PARTITIONS as usize,
            "creates never covered every partition: {landed:?}"
        );
        let n = out.len() as i64;
        let case = Case {
            tag: format!("{prefix}{n}"),
            a: 2 + n,
            b: 7 + 2 * n,
            note: format!("note-{prefix}{n}"),
        };
        let body = json!({"processDefinitionId": PROCESS, "variables": {"prompt": case.prompt()}})
            .to_string();
        let mut key = None;
        wait_for(
            "a committed create",
            Duration::from_secs(60),
            || match request(c.ports[via], "POST", "/v2/process-instances", Some(&body)) {
                Some((200, resp)) => {
                    let v: Value = serde_json::from_str(&resp).unwrap();
                    key = v["processInstanceKey"].as_str().map(str::to_string);
                    key.is_some()
                }
                _ => false,
            },
            c,
        );
        let key = key.unwrap();
        let p = nanobpmn_engine_core::partition_of(key.parse::<u64>().unwrap());
        landed[p as usize] += 1;
        out.push((key, case));
    }
    eprintln!(
        "[ai-agent] {} instances, per partition {landed:?}",
        out.len()
    );
    out
}

/// Searches `path` for `key` on EVERY member and merges the items, deduplicated
/// by `id_field`: each member's search reads only the read-model shards it owns,
/// so one member alone misses instances whose partition another member owns.
fn search(c: &Cluster, path: &str, key: &str, id_field: &str) -> Vec<Value> {
    let body = json!({"filter": {"processInstanceKey": key}, "page": {"limit": 100}}).to_string();
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for &port in &c.ports {
        let items = match request(port, "POST", path, Some(&body)) {
            Some((200, resp)) => serde_json::from_str::<Value>(&resp)
                .ok()
                .and_then(|v| v["items"].as_array().cloned())
                .unwrap_or_default(),
            _ => Vec::new(),
        };
        for item in items {
            if seen.insert(item[id_field].to_string()) {
                out.push(item);
            }
        }
    }
    out
}

/// A variable's value (the REST API returns it JSON-encoded as a string).
fn decoded(v: &Value) -> Value {
    v.as_str()
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_else(|| v.clone())
}

fn assert_stub_clean(stub: &StubModel, c: &Cluster) {
    stub.observed(|o| {
        assert!(
            o.errors.is_empty(),
            "the stub model received unexpected requests: {:#?}\n{}",
            o.errors,
            c.logs()
        );
    });
}

/// Waits for every instance to complete, then checks the script on both sides:
/// what the stub saw and what nano recorded.
fn assert_all_completed_per_script(c: &Cluster, stub: &StubModel, cases: &[(String, Case)]) {
    for (key, case) in cases {
        wait_for(
            &format!("instance {key} ({}) to complete", case.tag),
            Duration::from_secs(240),
            || {
                assert_stub_clean(stub, c);
                (0..NODES).any(|via| {
                    matches!(
                        request(c.ports[via], "GET", &format!("/v2/process-instances/{key}"), None),
                        Some((200, body)) if serde_json::from_str::<Value>(&body)
                            .is_ok_and(|v| v["state"] == "COMPLETED")
                    )
                })
            },
            c,
        );
    }
    assert_stub_clean(stub, c);
    stub.observed(|o| {
        for (_, case) in cases {
            let tag = &case.tag;
            assert_eq!(
                o.calls.get(tag).cloned().unwrap_or_default(),
                vec!["Sum", "Product", "Remember"],
                "case {tag}: tools the stub called"
            );
            let results = o.results.get(tag).cloned().unwrap_or_default();
            assert_eq!(
                results.keys().collect::<Vec<_>>(),
                vec!["Product", "Remember", "Sum"],
                "case {tag}: tool results the stub received (each verified on receipt)"
            );
            assert!(o.answered.contains(tag), "case {tag}: final answer served");
        }
    });
    for (key, case) in cases {
        let tag = &case.tag;
        // Tool activations nano recorded match the stub's script: each script
        // tool ran exactly once, all completed.
        let mut tools: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let elements = search(c, "/v2/element-instances/search", key, "elementInstanceKey");
        let agent_scope: Vec<String> = elements
            .iter()
            .filter(|e| e["elementId"] == "AI_Agent")
            .filter_map(|e| e["elementInstanceKey"].as_str().map(str::to_string))
            .collect();
        assert_eq!(
            agent_scope.len(),
            1,
            "case {tag}: one AI_Agent instance ({elements:?})"
        );
        for e in &elements {
            if let Some(id) = e["elementId"].as_str()
                && stub_openai::TOOLS.contains(&id)
            {
                tools
                    .entry(id.to_string())
                    .or_default()
                    .push(e["state"].as_str().unwrap_or_default().to_string());
            }
        }
        for tool in stub_openai::TOOLS {
            assert_eq!(
                tools.get(tool).map(Vec::as_slice),
                Some(&["COMPLETED".to_string()][..]),
                "case {tag}: element instances of tool {tool} ({tools:?})"
            );
        }
        // Final variables, keyed by (scopeKey, name): the agent's final answer
        // is mapped out to the process root; `remembered`, written by the
        // Remember tool's output mapping, lands in the root or AI_Agent scope
        // and never stays tool-local.
        let vars: BTreeMap<(String, String), Value> =
            search(c, "/v2/variables/search", key, "variableKey")
                .into_iter()
                .filter_map(|v| {
                    Some((
                        (
                            v["scopeKey"].as_str()?.to_string(),
                            v["name"].as_str()?.to_string(),
                        ),
                        decoded(&v["value"]),
                    ))
                })
                .collect();
        let remembered: Vec<&(String, String)> =
            vars.keys().filter(|(_, n)| n == "remembered").collect();
        assert_eq!(
            remembered.len(),
            1,
            "case {tag}: one `remembered` ({vars:?})"
        );
        let (scope, _) = remembered[0];
        assert!(
            scope == key || *scope == agent_scope[0],
            "case {tag}: `remembered` in scope {scope}, expected the root {key} or AI_Agent {} ({vars:?})",
            agent_scope[0]
        );
        assert_eq!(
            vars.get(remembered[0]),
            Some(&json!(case.note)),
            "case {tag}: the variable written by the Remember tool ({vars:?})"
        );
        let answer = vars
            .get(&(key.clone(), "agent".to_string()))
            .map(|a| a["responseText"].clone())
            .unwrap_or_default();
        assert_eq!(
            answer,
            json!(case.answer()),
            "case {tag}: the agent's final answer ({vars:?})"
        );
    }
}

fn setup(name: &str) -> (Cluster, StubModel) {
    let stub = StubModel::start();
    let mut c = boot(name);
    deploy(&c, 0, &agent_bpmn(&stub.endpoint()));
    c.start_connector(0);
    (c, stub)
}

/// Every instance of the fixture, spread over every partition, completes
/// following the stub's script, driven by the real connector.
#[test]
#[ignore = "needs the connector runtime: scripts/ai-agent-connector-harness.sh run"]
fn ai_agent_connector_drives_script_tools_on_rf3() {
    let (c, stub) = setup("drive");
    let cases = start_cases(&c, 0, "d", 6);
    assert_all_completed_per_script(&c, &stub, &cases);
}

/// A member that leads no partition (or, failing one, not the connector's
/// entry member) is crashed and restarted while every agent loop is held
/// between `Sum` and the parallel `Product` + `Remember` turn.
#[test]
#[ignore = "needs the connector runtime: scripts/ai-agent-connector-harness.sh run"]
fn ai_agent_connector_survives_a_non_leader_restart_mid_loop() {
    let (mut c, stub) = setup("restart");
    stub.hold(true);
    let cases = start_cases(&c, 0, "r", 6);
    wait_for(
        "every agent loop to reach the parallel tool turn",
        Duration::from_secs(240),
        || {
            assert_stub_clean(&stub, &c);
            stub.observed(|o| cases.iter().all(|(_, k)| o.gated.contains(&k.tag)))
        },
        &c,
    );
    let leaders = c.leaders(0).unwrap_or_default();
    let victim = (1..NODES)
        .find(|id| !leaders.contains(&(*id as i128)))
        .unwrap_or(NODES - 1);
    eprintln!("[ai-agent] leaders {leaders:?}: restarting node {victim} mid-loop");
    c.kill(victim);
    c.start(victim);
    wait_ready(&c, victim);
    wait_all_partitions_led(&c);
    assert!(c.running(victim), "node {victim} restarted\n{}", c.logs());
    stub.hold(false);
    assert_all_completed_per_script(&c, &stub, &cases);
}
