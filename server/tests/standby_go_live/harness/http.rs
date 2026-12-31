//! Plain HTTP requests that say why they got no answer.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use super::*;
use crate::ports;

/// Why a request got no usable answer.
#[derive(Debug)]
pub(crate) enum NoAnswer {
    /// Nothing listens there.
    Refused(std::io::Error),
    /// The connection was accepted, then nothing came for the whole wait.
    Silent(Duration),
    /// Part of an answer came, then nothing more for the whole wait.
    Stalled(Duration, String),
    /// The connection ended before a whole answer.
    Broken(String),
}

impl std::fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(e) => write!(f, "no connection ({e})"),
            Self::Silent(wait) => write!(f, "a connection, but no reply for {wait:?}"),
            Self::Stalled(wait, raw) => {
                write!(f, "a reply that stopped for {wait:?} after {raw:?}")
            }
            Self::Broken(why) => write!(f, "a connection that broke off ({why})"),
        }
    }
}

/// The status and the raw answer; `None` when no whole answer arrived.
pub(crate) fn request(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
    ask(port, method, path, body, BUDGET).ok()
}

/// Sends one request. Each read waits up to `wait`.
pub(crate) fn ask(
    port: u16,
    method: &str,
    path: &str,
    body: &str,
    wait: Duration,
) -> Result<(u16, String), NoAnswer> {
    use std::io::ErrorKind::{TimedOut, WouldBlock};
    let broken = |e: std::io::Error| NoAnswer::Broken(e.to_string());
    let mut stream = TcpStream::connect(("127.0.0.1", port)).map_err(NoAnswer::Refused)?;
    stream.set_read_timeout(Some(wait)).map_err(broken)?;
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).map_err(broken)?;
    let mut raw = Vec::new();
    let read = stream.read_to_end(&mut raw);
    let missing = missing_part(&raw);
    // On an error, `raw` still holds what came before it.
    let raw = String::from_utf8_lossy(&raw).into_owned();
    read.map_err(|e| match e.kind() {
        WouldBlock | TimedOut if raw.is_empty() => NoAnswer::Silent(wait),
        WouldBlock | TimedOut => NoAnswer::Stalled(wait, raw.clone()),
        _ => NoAnswer::Broken(format!("{e} after {raw:?}")),
    })?;
    if let Some(missing) = missing {
        return Err(NoAnswer::Broken(format!("{missing}: {raw:?}")));
    }
    let status = raw.split_whitespace().nth(1).and_then(|s| s.parse().ok());
    match status {
        Some(status) => Ok((status, raw)),
        None => Err(NoAnswer::Broken(format!("not an HTTP answer: {raw:?}"))),
    }
}

/// What `raw` lacks to be a whole answer, by the framing it declares: the end
/// of its headers, its last chunk, or some of the body its `Content-Length`
/// announces.
fn missing_part(raw: &[u8]) -> Option<String> {
    let Some(head) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Some("no end of the headers".to_string());
    };
    let body = &raw[head + 4..];
    let headers = String::from_utf8_lossy(&raw[..head]);
    let header = |name: &str| {
        headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    };
    if header("transfer-encoding").is_some_and(|v| v.eq_ignore_ascii_case("chunked")) {
        let ended = body.ends_with(b"0\r\n\r\n");
        return (!ended).then(|| "no last chunk".to_string());
    }
    let length: usize = header("content-length")?.parse().ok()?;
    let got = body.len();
    (got < length).then(|| format!("{got} of {length} body bytes"))
}

/// A server that restarts under a request acknowledged nothing: no answer,
/// or part of one, is `None`, never a panic of the worker that asked.
#[test]
fn a_cut_off_answer_acknowledges_nothing() {
    for (answer, acknowledged) in [
        ("", None),
        ("HTTP/1.1 204 No Con", None),
        ("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n{\"a\"", None),
        (
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n9\r\n{\"a\"",
            None,
        ),
        ("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", Some(200)),
        ("HTTP/1.1 204 No Content\r\n\r\n", Some(204)),
    ] {
        let [port] = ports::reserve_ports();
        // port-owner: the `served` thread, until it answered. The port is leased,
        // so no other test answers on it afterwards.
        let server = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
        let served = std::thread::spawn(move || {
            let (mut stream, _) = server.accept().unwrap();
            // The whole request, so the close is not a reset.
            let mut got = Vec::new();
            let mut buf = [0; 1024];
            while !got.ends_with(b"\r\n\r\n{}") {
                let n = stream.read(&mut buf).unwrap();
                assert!(n > 0, "the request was cut off");
                got.extend_from_slice(&buf[..n]);
            }
            stream.write_all(answer.as_bytes()).unwrap();
        });
        assert_eq!(complete(port, "1"), acknowledged, "{answer:?}");
        served.join().unwrap();
        // Nothing listens any more.
        assert_eq!(complete(port, "1"), None);
    }
}

pub(crate) fn json(raw: &str) -> serde_json::Value {
    let body = raw.split_once("\r\n\r\n").unwrap().1;
    let body = match (body.find('{'), body.rfind('}')) {
        (Some(a), Some(b)) => &body[a..=b],
        _ => body,
    };
    serde_json::from_str(body).unwrap_or_else(|e| panic!("{e}: {raw}"))
}

/// A refused connection, one without a reply, one whose reply stops and one that
/// ends early are told apart.
#[test]
fn a_request_without_an_answer_says_why() {
    // port-owner: the test, then the `closer` thread, until it answered.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let get = |wait| ask(port, "GET", "/", "", wait);
    // Accepted by the kernel, never answered.
    let silent = get(Duration::from_millis(100));
    assert!(matches!(silent, Err(NoAnswer::Silent(_))), "{silent:?}");
    let closer = std::thread::spawn(move || {
        // The first connection is the silent one's.
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 1024]);
        }
    });
    let broken = get(BUDGET);
    assert!(matches!(broken, Err(NoAnswer::Broken(_))), "{broken:?}");
    closer.join().unwrap();
    // port-owner: the `staller` thread, until the test has read its part.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (done, wait) = std::sync::mpsc::channel::<()>();
    let staller = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let part = b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\npart";
        stream.write_all(part).unwrap();
        let _ = wait.recv();
    });
    // Long enough for the part to arrive on a busy machine.
    let stalled = ask(port, "GET", "/", "", Duration::from_secs(5));
    assert!(
        matches!(&stalled, Err(NoAnswer::Stalled(_, raw)) if raw.ends_with("part")),
        "{stalled:?}"
    );
    drop(done);
    staller.join().unwrap();
    // A clean close before the end of an answer, wherever it cuts: in the status
    // line, in the headers, before the blank line that ends them, in the body.
    for (part, reason) in [
        ("HTTP/1.1 200", "no end of the headers"),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9",
            "no end of the headers",
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n",
            "no end of the headers",
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\npart",
            "4 of 9 body bytes",
        ),
    ] {
        // port-owner: the `cutter` thread, until it answered the one request.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let cutter = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            // Closing with the request unread would reset the connection instead.
            let _ = stream.read(&mut [0; 1024]);
            stream.write_all(part.as_bytes()).unwrap();
        });
        let cut = ask(port, "GET", "/", "", BUDGET);
        assert!(
            matches!(&cut, Err(NoAnswer::Broken(why)) if why.contains(reason)),
            "{part:?}: {cut:?}"
        );
        cutter.join().unwrap();
    }
    let [free] = ports::reserve_ports::<1>();
    let refused = ask(free, "GET", "/", "", BUDGET);
    assert!(matches!(refused, Err(NoAnswer::Refused(_))), "{refused:?}");
}
