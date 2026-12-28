//! A scripted, deterministic stub of the OpenAI Chat Completions API (#3388).
//!
//! The Camunda AI Agent connector's OpenAI-compatible provider is pointed at
//! this server instead of a real model. Every conversation follows one script,
//! decided only from the request's message history (so a retried or replayed
//! agent turn gets the same answer):
//!
//! 1. no tool results yet → call `Sum {a, b}`;
//! 2. the `Sum` result → call `Product {a, b}` and `Remember {note}` in
//!    parallel (this turn can be held behind a gate, see [`StubModel::hold`]);
//! 3. all three results → a final text answer.
//!
//! The user prompt names the conversation: `case=<tag> a=<n> b=<n> note=<s>`.
//! Each tool result the stub receives is checked against the value the script
//! tool must produce (`a + b`, `a * b`, `note`). Anything unexpected — a wrong
//! result, an unknown path, a tool missing from the advertised `tools`, a
//! history that fits no step — is recorded as an error and answered with a
//! 500, and the harness fails on any recorded error.
//!
//! Std only, bound to `127.0.0.1`: no network access beyond localhost.
//!
//! Include with `#[path = "support/stub_openai.rs"] mod stub_openai;`.

#![allow(dead_code, reason = "shared test support; each harness uses a subset")]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

/// The script tools every conversation must be offered.
pub const TOOLS: [&str; 3] = ["Sum", "Product", "Remember"];

/// One conversation's inputs, parsed from its user prompt.
#[derive(Clone, Debug, PartialEq)]
pub struct Case {
    pub tag: String,
    pub a: i64,
    pub b: i64,
    pub note: String,
}

impl Case {
    /// The user prompt that names this case.
    pub fn prompt(&self) -> String {
        format!(
            "case={} a={} b={} note={}",
            self.tag, self.a, self.b, self.note
        )
    }

    /// Parses [`Case::prompt`] back out of a user message.
    pub fn parse(text: &str) -> Option<Case> {
        let mut fields = BTreeMap::new();
        for word in text.split_whitespace() {
            if let Some((k, v)) = word.split_once('=') {
                fields.insert(k, v);
            }
        }
        Some(Case {
            tag: fields.get("case")?.to_string(),
            a: fields.get("a")?.parse().ok()?,
            b: fields.get("b")?.parse().ok()?,
            note: fields.get("note")?.to_string(),
        })
    }

    /// The final answer of the script.
    pub fn answer(&self) -> String {
        format!(
            "done {} sum={} product={} note={}",
            self.tag,
            self.a + self.b,
            self.a * self.b,
            self.note
        )
    }

    fn call_id(&self, tool: &str) -> String {
        format!("{}-{}", self.tag, tool.to_ascii_lowercase())
    }

    /// What tool `tool` must return for this case.
    fn expected(&self, tool: &str) -> Value {
        match tool {
            "Sum" => json!(self.a + self.b),
            "Product" => json!(self.a * self.b),
            _ => json!(self.note),
        }
    }
}

/// Which step of the script a request is at.
#[derive(Clone, Debug, PartialEq)]
pub enum Step {
    /// Call these tools (`(call id, tool name, arguments)`).
    Call(Vec<(String, String, Value)>),
    /// Answer with this final text.
    Answer(String),
}

impl Step {
    /// Whether this is the gated (parallel) step.
    pub fn is_parallel(&self) -> bool {
        matches!(self, Step::Call(calls) if calls.len() > 1)
    }
}

/// A decision for one request: the conversation, its step, and the tool
/// results it carried (`tool name → content as received`).
#[derive(Clone, Debug, PartialEq)]
pub struct Decision {
    pub case: Case,
    pub step: Step,
    pub results: BTreeMap<String, Value>,
}

/// The text of a message's `content` (a string, or an array of text parts).
fn text_of(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join(" "),
        _ => String::new(),
    }
}

/// A tool result's content as a JSON value: the connector serialises the
/// result, so `8` arrives as `"8"` and a string as `"\"x\""` (or raw).
fn result_value(content: &Value) -> Value {
    let text = text_of(content);
    serde_json::from_str(&text).unwrap_or(Value::String(text))
}

fn same(got: &Value, want: &Value) -> bool {
    match (got.as_f64(), want.as_f64()) {
        (Some(g), Some(w)) => g == w,
        _ => got == want,
    }
}

/// Pure script kernel: decides the reply to one Chat Completions request body,
/// or why it is unexpected.
pub fn decide(body: &Value) -> Result<Decision, String> {
    let messages = body["messages"]
        .as_array()
        .ok_or("request has no `messages` array")?;
    let case = messages
        .iter()
        .filter(|m| m["role"] == "user")
        .find_map(|m| Case::parse(&text_of(&m["content"])))
        .ok_or("no user message names a `case=… a=… b=… note=…`")?;
    let offered: BTreeSet<&str> = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| t["function"]["name"].as_str())
        .collect();
    for tool in TOOLS {
        if !offered.contains(tool) {
            return Err(format!(
                "case {}: tool {tool} not offered (tools: {offered:?})",
                case.tag
            ));
        }
    }
    // Walk the history in order: a result must answer a call issued EARLIER
    // in the history, and a new assistant turn may only start once every
    // call of the previous turn is answered. So `Sum` is called and answered
    // before the parallel turn, and the parallel results (either order)
    // follow their calls.
    let mut issued: BTreeMap<String, String> = BTreeMap::new();
    let mut pending: BTreeSet<String> = BTreeSet::new();
    let mut results = BTreeMap::new();
    for m in messages {
        if m["role"] == "assistant" {
            let calls = m["tool_calls"].as_array().cloned().unwrap_or_default();
            if calls.is_empty() {
                continue;
            }
            if !pending.is_empty() {
                return Err(format!(
                    "case {}: assistant turn before results for calls {pending:?}",
                    case.tag
                ));
            }
            for call in &calls {
                if let (Some(id), Some(name)) =
                    (call["id"].as_str(), call["function"]["name"].as_str())
                {
                    issued.insert(id.to_string(), name.to_string());
                    pending.insert(id.to_string());
                }
            }
            continue;
        }
        if m["role"] != "tool" {
            continue;
        }
        let id = m["tool_call_id"].as_str().unwrap_or_default();
        let Some(tool) = issued.get(id).cloned() else {
            return Err(format!(
                "case {}: result for a tool call {id:?} not issued earlier in the history",
                case.tag
            ));
        };
        if *id != case.call_id(&tool) {
            return Err(format!(
                "case {}: tool {tool} answered under call id {id:?}",
                case.tag
            ));
        }
        let got = result_value(&m["content"]);
        let want = case.expected(&tool);
        if !same(&got, &want) {
            return Err(format!(
                "case {}: tool {tool} returned {got} (raw {}), expected {want}",
                case.tag, m["content"]
            ));
        }
        if !pending.remove(id) || results.insert(tool.clone(), got).is_some() {
            return Err(format!("case {}: tool {tool} answered twice", case.tag));
        }
    }
    if !pending.is_empty() {
        return Err(format!(
            "case {}: request sent with calls {pending:?} unanswered",
            case.tag
        ));
    }
    let have: Vec<&str> = results.keys().map(String::as_str).collect();
    let call = |tool: &str, args: Value| (case.call_id(tool), tool.to_string(), args);
    let step = match have.as_slice() {
        [] => Step::Call(vec![call("Sum", json!({"a": case.a, "b": case.b}))]),
        ["Sum"] => Step::Call(vec![
            call("Product", json!({"a": case.a, "b": case.b})),
            call("Remember", json!({"note": case.note})),
        ]),
        ["Product", "Remember", "Sum"] => Step::Answer(case.answer()),
        other => {
            return Err(format!(
                "case {}: tool results {other:?} fit no step of the script",
                case.tag
            ));
        }
    };
    Ok(Decision {
        case,
        step,
        results,
    })
}

/// The Chat Completions response for `step`.
pub fn response(step: &Step) -> Value {
    let (message, finish) = match step {
        Step::Call(calls) => (
            json!({
                "role": "assistant",
                "content": null,
                "tool_calls": calls.iter().map(|(id, name, args)| json!({
                    "id": id,
                    "type": "function",
                    "function": {"name": name, "arguments": args.to_string()},
                })).collect::<Vec<_>>(),
            }),
            "tool_calls",
        ),
        Step::Answer(text) => (json!({"role": "assistant", "content": text}), "stop"),
    };
    json!({
        "id": "chatcmpl-stub",
        "object": "chat.completion",
        "created": 0,
        "model": "stub-model",
        "choices": [{"index": 0, "message": message, "finish_reason": finish}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
    })
}

/// What the stub observed, for the harness's assertions.
#[derive(Default, Debug)]
pub struct Observed {
    /// Every unexpected request, verbatim reason.
    pub errors: Vec<String>,
    /// Per case tag: the tools the stub asked for (in order, deduplicated).
    pub calls: BTreeMap<String, Vec<String>>,
    /// Per case tag: the verified tool results it received.
    pub results: BTreeMap<String, BTreeMap<String, Value>>,
    /// Case tags whose final answer was served.
    pub answered: BTreeSet<String>,
    /// Case tags that reached the gated parallel step.
    pub gated: BTreeSet<String>,
    /// Requests served.
    pub requests: usize,
}

/// A running stub model server.
pub struct StubModel {
    pub port: u16,
    observed: Arc<Mutex<Observed>>,
    held: Arc<AtomicBool>,
}

impl StubModel {
    /// Starts the stub on a free localhost port.
    pub fn start() -> StubModel {
        // port-owner: the accept thread, until the process exits.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let observed = Arc::new(Mutex::new(Observed::default()));
        let held = Arc::new(AtomicBool::new(false));
        let (o, h) = (observed.clone(), held.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (o, h) = (o.clone(), h.clone());
                std::thread::spawn(move || serve(stream, &o, &h));
            }
        });
        StubModel {
            port,
            observed,
            held,
        }
    }

    /// The OpenAI-compatible endpoint (base URL) to configure.
    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}/v1", self.port)
    }

    /// While held, the parallel step's response is withheld (the request
    /// waits), so a test can act while every loop is mid-flight.
    pub fn hold(&self, on: bool) {
        self.held.store(on, Ordering::SeqCst);
    }

    /// Reads the observations.
    pub fn observed<R>(&self, f: impl FnOnce(&Observed) -> R) -> R {
        f(&self.observed.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

/// Reads one HTTP request: `(method, path, body)`.
fn read_request(stream: &TcpStream) -> Option<(String, String, Vec<u8>)> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut length = 0usize;
    let mut chunked = false;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).ok()?;
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        let (k, v) = header.split_once(':')?;
        let (k, v) = (k.trim().to_ascii_lowercase(), v.trim());
        if k == "content-length" {
            length = v.parse().ok()?;
        } else if k == "transfer-encoding" && v.eq_ignore_ascii_case("chunked") {
            chunked = true;
        }
    }
    let mut body = Vec::new();
    if chunked {
        loop {
            let mut size = String::new();
            reader.read_line(&mut size).ok()?;
            let size = usize::from_str_radix(size.trim().split(';').next()?, 16).ok()?;
            let mut chunk = vec![0; size + 2];
            reader.read_exact(&mut chunk).ok()?;
            if size == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..size]);
        }
    } else {
        body.resize(length, 0);
        reader.read_exact(&mut body).ok()?;
    }
    Some((method, path, body))
}

fn write_response(mut stream: &TcpStream, status: u16, body: &str) {
    let reason = if status == 200 { "OK" } else { "Error" };
    let _ = write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.flush();
}

fn serve(stream: TcpStream, observed: &Mutex<Observed>, held: &AtomicBool) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let Some((method, path, body)) = read_request(&stream) else {
        return;
    };
    let lock = || observed.lock().unwrap_or_else(|e| e.into_inner());
    let fail = |reason: String| {
        eprintln!("[stub-model] unexpected request: {reason}");
        lock().errors.push(reason.clone());
        write_response(
            &stream,
            500,
            &json!({"error": {"message": reason, "type": "stub_script_violation"}}).to_string(),
        );
    };
    if method != "POST" || !path.ends_with("/chat/completions") {
        return fail(format!("unexpected {method} {path}"));
    }
    let decision = serde_json::from_slice::<Value>(&body)
        .map_err(|e| format!("request body is not JSON: {e}"))
        .and_then(|v| decide(&v));
    let decision = match decision {
        Ok(d) => d,
        Err(reason) => return fail(reason),
    };
    let tag = decision.case.tag.clone();
    if decision.step.is_parallel() {
        lock().gated.insert(tag.clone());
        while held.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    {
        let mut o = lock();
        o.requests += 1;
        // Accumulate: handlers race, and an older (or retried) turn carries
        // fewer results; it must never replace results verified later.
        let verified = o.results.entry(tag.clone()).or_default();
        for (tool, value) in &decision.results {
            verified.insert(tool.clone(), value.clone());
        }
        match &decision.step {
            Step::Call(calls) => {
                let seen = o.calls.entry(tag).or_default();
                for (_, name, _) in calls {
                    if !seen.contains(name) {
                        seen.push(name.clone());
                    }
                }
            }
            Step::Answer(_) => {
                o.answered.insert(tag);
            }
        }
    }
    write_response(&stream, 200, &response(&decision.step).to_string());
}
