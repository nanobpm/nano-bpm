//! What the tests ask a node for: creates, jobs, searches and deployments.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::TcpStream;

use super::*;

/// How much one search or activation asks for. Small, so that a go-live under
/// load needs many: no request then limits how much load a test may take.
pub(crate) const PAGE: usize = 100;

/// Creates one instance; its key when the server acknowledged it.
pub(crate) fn create(port: u16) -> Option<String> {
    create_of(port, "demo")
}

/// [`create`] for `process`.
pub(crate) fn create_of(port: u16, process: &str) -> Option<String> {
    let body = format!(r#"{{"processDefinitionId":"{process}"}}"#);
    let (status, raw) = request(port, "POST", "/v2/process-instances", &body)?;
    (status == 200).then(|| {
        json(&raw)["processInstanceKey"]
            .as_str()
            .unwrap()
            .to_string()
    })
}

pub(crate) fn create_n(port: u16, n: usize) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    add_new(
        &mut keys,
        (0..n).map(|_| create(port).expect("an acknowledged create")),
    );
    keys
}

/// Adds the keys of acknowledged creates to `acked`. Each must be new: a key
/// given out twice would count two creates as one and hide a lost instance.
pub(crate) fn add_new(acked: &mut BTreeSet<String>, keys: impl IntoIterator<Item = String>) {
    for key in keys {
        assert!(!acked.contains(&key), "key {key} was given out twice");
        acked.insert(key);
    }
}

/// Activates up to `max` jobs and returns each one's key and instance, which
/// must be live: the server names no process for a job whose instance is gone.
pub(crate) fn activate(port: u16, max: usize, lock_ms: u64) -> Vec<(String, String)> {
    activate_of(port, "demo", "demo-work", max, lock_ms)
}

/// [`activate`] for the jobs of type `job_type`, all of them of `process`.
pub(crate) fn activate_of(
    port: u16,
    process: &str,
    job_type: &str,
    max: usize,
    lock_ms: u64,
) -> Vec<(String, String)> {
    let body = format!(
        r#"{{"type":"{job_type}","maxJobsToActivate":{max},"timeout":{lock_ms},"requestTimeout":-1}}"#
    );
    let (status, raw) = request(port, "POST", "/v2/jobs/activation", &body).unwrap();
    assert_eq!(status, 200, "{raw}");
    json(&raw)["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|j| {
            assert_eq!(j["processDefinitionId"], process, "no live instance: {j}");
            let key = |name: &str| j[name].as_str().unwrap().to_string();
            (key("jobKey"), key("processInstanceKey"))
        })
        .collect()
}

/// Activates every job, page by page, until none is left.
pub(crate) fn activate_all(port: u16) -> Vec<(String, String)> {
    let mut jobs = Vec::new();
    loop {
        // Locked for longer than any test runs, so none is handed out again.
        let page = activate(port, PAGE, 600_000);
        if page.is_empty() {
            return jobs;
        }
        jobs.extend(page);
    }
}

/// The answer to a job completion; `None` when there was none, for example
/// because the server restarted.
pub(crate) fn complete(port: u16, job: &str) -> Option<u16> {
    let path = format!("/v2/jobs/{job}/completion");
    request(port, "POST", &path, "{}").map(|(status, _)| status)
}

/// What a search lists over all its pages, and the count it reports.
pub(crate) struct Found {
    pub(crate) keys: Vec<String>,
    pub(crate) total: u64,
    /// The count is capped: more match than it says.
    pub(crate) more: bool,
}

/// Every instance the search API lists for `filter`, `limit` per page.
pub(crate) fn search_instances(port: u16, filter: &serde_json::Value, limit: usize) -> Found {
    let mut found = Found {
        keys: Vec::new(),
        total: 0,
        more: false,
    };
    let mut page = serde_json::json!({ "limit": limit });
    for first in std::iter::once(true).chain(std::iter::repeat(false)) {
        let body = serde_json::json!({ "filter": filter, "page": page }).to_string();
        let path = "/v2/process-instances/search";
        let (status, raw) = request(port, "POST", path, &body).unwrap();
        assert_eq!(status, 200, "{raw}");
        let v = json(&raw);
        if first {
            found.total = v["page"]["totalItems"].as_u64().unwrap();
            found.more = v["page"]["hasMoreTotalItems"].as_bool().unwrap_or(false);
        }
        let items = v["items"].as_array().unwrap();
        let keys = items.iter().map(|i| &i["processInstanceKey"]);
        found
            .keys
            .extend(keys.map(|k| k.as_str().unwrap().to_string()));
        let Some(end) = v["page"]["endCursor"].as_str() else {
            break;
        };
        if items.is_empty() {
            break;
        }
        assert_ne!(page["after"], *end, "the same page again: {raw}");
        page = serde_json::json!({ "limit": limit, "after": end });
    }
    found
}

/// The instances the search API lists, one entry per listed item.
pub(crate) fn searched(port: u16) -> Vec<String> {
    search_instances(port, &serde_json::json!({}), PAGE).keys
}

/// A search helper that stopped at its first page would miss instances.
#[test]
fn the_search_helper_reads_every_page() {
    let pair = Pair::new("pages");
    let source = pair.source(&[]);
    let acked = create_n(source.port, 7);
    holds_all(source.port, &acked);
    for limit in [1, 3, 7, 8] {
        let found = search_instances(source.port, &serde_json::json!({}), limit);
        assert_eq!(found.keys.len(), 7, "limit {limit}: each listed once");
        assert_eq!(found.keys.into_iter().collect::<BTreeSet<_>>(), acked);
        assert_eq!((found.total, found.more), (7, false));
    }
}

/// Deploys the BPMN model `xml` as the resource `name`.
pub(crate) fn deploy(port: u16, name: &str, xml: &str) {
    let body = format!(
        "--b\r\nContent-Disposition: form-data; name=\"resources\"; filename=\"{name}\"\r\n\
         Content-Type: application/xml\r\n\r\n{xml}\r\n--b--\r\n"
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let req = format!(
        "POST /v2/deployments HTTP/1.1\r\nHost: localhost\r\n\
         Content-Type: multipart/form-data; boundary=b\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
}
