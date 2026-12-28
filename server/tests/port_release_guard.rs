//! Guard (#4656): no harness picks a port with a `bind` to port 0, releases it
//! and passes its number on. The port is in the ephemeral range, so any other
//! `bind` to port 0 or outgoing connection can take it before the server binds
//! it. `support/ports.rs` leases ports that nothing else is given.
//!
//! The check reads the source text: it knows the shapes such a helper takes, and
//! a listener that stays bound (a mock server) passes.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::PathBuf;

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// `source` without comment lines, and without whitespace except one space
/// between two words, so the layout rustfmt picks does not matter.
fn compact(source: &str) -> String {
    let code = source
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"));
    let mut out = String::new();
    for token in code.flat_map(str::split_whitespace) {
        if out.ends_with(is_word) && token.starts_with(is_word) {
            out.push(' ');
        }
        out.push_str(token);
    }
    out
}

/// The offsets of `word` in `text`, as a whole word.
fn word_offsets<'a>(text: &'a str, word: &'a str) -> impl Iterator<Item = usize> + 'a {
    text.match_indices(word).filter_map(move |(at, _)| {
        let whole = !text[..at].ends_with(is_word) && !text[at + word.len()..].starts_with(is_word);
        whole.then_some(at)
    })
}

/// The text up to the parenthesis that closes an already open one.
fn argument(text: &str) -> &str {
    let mut depth = 1;
    let end = text.find(|c| {
        depth += i32::from(c == '(') - i32::from(c == ')');
        depth == 0
    });
    &text[..end.unwrap_or(text.len())]
}

/// Why the listener bound to port 0 between `before` and `after` does not stay
/// bound while its port number is in use, or `None` if it does.
fn released(before: &str, after: &str) -> Option<&'static str> {
    let start = before.rfind([';', '{', '}']).map_or(0, |at| at + 1);
    let name = before[start..]
        .trim_end_matches("std::net::")
        .trim_end_matches("tokio::net::")
        .strip_prefix("let ")
        .and_then(|binding| binding.strip_suffix('='))
        .map(|name| name.trim_start_matches("mut "))
        .filter(|name| name.chars().all(is_word));
    let (statement, rest) = after.split_once(';').unwrap_or((after, ""));
    let Some(name) = name.filter(|_| !statement.contains("local_addr")) else {
        return Some("the listener is not kept in a variable");
    };

    // The rest of the function that binds it.
    let body = &rest[..rest.find("fn ").unwrap_or(rest.len())];
    if body.contains(&format!("drop({name})")) {
        return Some("the listener is dropped");
    }
    let mut used = false;
    let mut returned = false;
    for at in word_offsets(body, name) {
        match body[at + name.len()..].strip_prefix(".local_addr()") {
            Some(tail) => {
                let ends_block = tail
                    .find([';', '{', '}'])
                    .is_some_and(|end| tail[end..].starts_with('}'));
                let starts_statement = at == 0 || body[..at].ends_with([';', '{', '}']);
                returned |= ends_block && starts_statement;
            }
            None => used = true,
        }
    }
    // A test holds the listener to its end; a helper releases it on return.
    let in_test = before.rfind("fn ").is_some_and(|at| {
        let item = &before[..at];
        item[item.rfind([';', '}']).map_or(0, |end| end + 1)..].contains("test]")
    });
    (!used && (returned || !in_test)).then_some("only the port number outlives the listener")
}

/// The reason for each `bind` to port 0 in `source` that releases its port.
fn releases(source: &str) -> Vec<&'static str> {
    const BIND: &str = "TcpListener::bind(";
    let code = compact(source);
    code.match_indices(BIND)
        .filter_map(|(at, _)| {
            let argument = argument(&code[at + BIND.len()..]);
            if !argument.contains(":0\"") && !format!("{argument})").contains(",0)") {
                return None;
            }
            let after = &code[at + BIND.len() + argument.len()..];
            released(&code[..at], after)
        })
        .collect()
}

#[test]
fn a_released_port_is_found() {
    for source in [
        // The helper this guard was written for.
        "fn reserve_port() -> u16 {
            TcpListener::bind(\"127.0.0.1:0\")
                .unwrap().local_addr().unwrap().port()
        }",
        "fn f() -> u16 {
            let l = std::net::TcpListener::bind((\"127.0.0.1\", 0)).unwrap();
            l.local_addr().unwrap().port()
        }",
        "fn f() -> u16 {
            let l = TcpListener::bind(\"127.0.0.1:0\").unwrap();
            let port = l.local_addr().unwrap().port();
            port
        }",
        "fn f() -> Vec<u16> {
            let held: Vec<_> = (0..3)
                .map(|_| TcpListener::bind(\"127.0.0.1:0\").unwrap())
                .collect();
            held.iter().map(|l| l.local_addr().unwrap().port()).collect()
        }",
        "#[test]
        fn t() {
            let port = {
                let l = TcpListener::bind(\"127.0.0.1:0\").unwrap();
                l.local_addr().unwrap().port()
            };
            boot(port);
        }",
        "#[test]
        fn t() {
            let l = TcpListener::bind(\"127.0.0.1:0\").unwrap();
            let port = l.local_addr().unwrap().port();
            drop(l);
            boot(port);
        }",
    ] {
        assert_eq!(releases(source).len(), 1, "{source}");
    }
}

#[test]
fn a_listener_that_stays_bound_passes() {
    for source in [
        "fn start() -> u16 {
            let listener = TcpListener::bind(\"127.0.0.1:0\").unwrap();
            let port = listener.local_addr().unwrap().port();
            std::thread::spawn(move || for s in listener.incoming() { serve(s) });
            port
        }",
        "#[test]
        fn t() {
            let upstream = TcpListener::bind(\"127.0.0.1:0\").unwrap();
            let proxy = Proxy::start(upstream.local_addr().unwrap().port());
            proxy.check();
        }",
        "fn on(port: u16) { drop(TcpListener::bind((\"127.0.0.1\", port))); }",
    ] {
        assert_eq!(releases(source), Vec::<&str>::new(), "{source}");
    }
}

#[test]
fn no_harness_releases_a_port_it_passes_on() {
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
                for why in releases(&std::fs::read_to_string(&path).unwrap()) {
                    found.push(format!("{}: {why}", path.display()));
                }
            }
        }
    }
    assert!(
        found.is_empty(),
        "a port from a `bind` to port 0 is released before use; take it from \
         `ports::reserve_ports` or `ports::reserve_node_ports` (support/ports.rs):\n{}",
        found.join("\n")
    );
}
