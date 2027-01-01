//! An in-test read-model exporter: a loopback HTTP server that acknowledges
//! every `POST /ingest` batch, so members spawned with
//! `NANOBPMN_READ_EXPORTER=remote` advance their export watermark.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helper module: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] code under tests/"
)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct MockExporter {
    port: u16,
    ingested: Arc<AtomicUsize>,
}

impl MockExporter {
    /// Serves until the test process exits.
    pub fn start() -> Self {
        // port-owner: the accept thread, until the process exits.
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind the mock exporter");
        let port = listener.local_addr().unwrap().port();
        let ingested = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&ingested);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let count = Arc::clone(&count);
                std::thread::spawn(move || serve(stream, &count));
            }
        });
        Self { port, ingested }
    }

    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}/ingest", self.port)
    }

    /// Batches acknowledged so far.
    pub fn ingested(&self) -> usize {
        self.ingested.load(Ordering::Relaxed)
    }
}

/// Answers every request on one keep-alive connection until the peer closes
/// it (a killed member may do so mid-request).
fn serve(stream: TcpStream, ingested: &AtomicUsize) {
    let mut reader = BufReader::new(stream);
    while let Some((request_line, length)) = read_head(&mut reader) {
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        let status = if request_line.starts_with("POST /ingest ") {
            ingested.fetch_add(1, Ordering::Relaxed);
            "200 OK"
        } else {
            "404 Not Found"
        };
        let response = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
        if reader.get_mut().write_all(response.as_bytes()).is_err() {
            return;
        }
    }
}

/// The request line and `Content-Length` of the next request, or `None` once
/// the connection is closed.
fn read_head(reader: &mut impl BufRead) -> Option<(String, usize)> {
    let mut next = || {
        let mut line = String::new();
        let read = reader.read_line(&mut line).ok()?;
        (read > 0).then(|| line.trim_end().to_string())
    };
    let request_line = next()?;
    let mut length = 0;
    loop {
        let line = next()?;
        if line.is_empty() {
            return Some((request_line, length));
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse().ok()?;
        }
    }
}
