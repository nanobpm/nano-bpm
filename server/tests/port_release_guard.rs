//! Guard (#4656): no harness picks a port with a `bind` to port 0, releases it
//! and passes its number on. The port is in the ephemeral range, so any other
//! `bind` to port 0 or outgoing connection can take it before the server binds
//! it. `support/ports.rs` leases ports that nothing else is given.
//!
//! Who owns a listener, and for how long, is not visible in the source text
//! without Rust's scoping rules, so the guard does not guess. Every
//! `TcpListener::bind` in `server/tests/` says it, in a comment right above:
//!
//! ```text
//! // port-owner: the accept thread keeps the listener.
//! let listener = TcpListener::bind("127.0.0.1:0").unwrap();
//! ```
//!
//! The guard checks that the statement is there. Whether it is true is for the
//! author and the reviewer.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::PathBuf;

const BIND: &str = "TcpListener::bind";
const MARKER: &str = "// port-owner: ";

/// The line numbers of the binds in `source` that no comment with a
/// `port-owner` explains. The comment block must end on the line above.
fn unexplained(source: &str) -> Vec<usize> {
    let mut explained = false;
    let mut found = Vec::new();
    for (number, line) in (1..).zip(source.lines().map(str::trim)) {
        if line.starts_with("//") {
            explained |= line.starts_with(MARKER);
            continue;
        }
        if line.contains(BIND) && !explained {
            found.push(number);
        }
        explained = false;
    }
    found
}

#[test]
fn a_bind_without_an_owner_is_found() {
    for source in [
        "TcpListener::bind(\"127.0.0.1:0\").unwrap().local_addr()",
        "let l = std::net::TcpListener::bind((\"127.0.0.1\", 0)).unwrap();",
        // Port 0 behind a name, or `bind` passed as a function.
        "let l = TcpListener::bind(addr).unwrap();",
        "let l = addrs.map(TcpListener::bind);",
        "// Any free port.\nlet l = TcpListener::bind(addr);",
        // No reason given.
        "// port-owner:\nlet l = TcpListener::bind(addr);",
        // The comment belongs to other code.
        "// port-owner: the test.\nlet a = 1;\nlet l = TcpListener::bind(addr);",
        "// port-owner: the test.\n\nlet l = TcpListener::bind(addr);",
        "// port-owner: the test.\nlet a = TcpListener::bind(x);\nlet b = TcpListener::bind(y);",
    ] {
        assert_eq!(unexplained(source), [source.lines().count()], "{source}");
    }
}

#[test]
fn a_bind_with_an_owner_passes() {
    for source in [
        "// port-owner: the test, to its end.\nlet l = TcpListener::bind(addr);",
        "// port-owner: the thread,\n// until it exits.\nlet l = TcpListener::bind(addr);",
        "// Upstream.\n// port-owner: the test.\nlet l = TcpListener::bind(addr);",
        "let l =\n    // port-owner: the test.\n    TcpListener::bind(addr);",
        "/// Not `TcpListener::bind`.\nuse std::net::TcpListener;",
    ] {
        assert_eq!(unexplained(source), [0; 0], "{source}");
    }
}

#[test]
fn every_bind_in_the_harnesses_names_the_owner_of_its_port() {
    let mut stack = vec![PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests")];
    let mut found = Vec::new();
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|x| x == "rs")
                && !path.ends_with("port_release_guard.rs")
            {
                for line in unexplained(&std::fs::read_to_string(&path).unwrap()) {
                    found.push(format!("{}:{line}", path.display()));
                }
            }
        }
    }
    assert!(
        found.is_empty(),
        "a `{BIND}` needs a `{MARKER}<who keeps the port, and how long>` comment right \
         above it. If only the port number is wanted, for a server that binds it later, take \
         it from `ports::reserve_ports` or `ports::reserve_node_ports` (support/ports.rs):\n{}",
        found.join("\n")
    );
}
