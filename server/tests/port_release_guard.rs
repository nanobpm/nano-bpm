//! Guard (#4656): no harness picks a port with a `bind` to port 0, releases it
//! and passes its number on. The port is in the ephemeral range, so any other
//! `bind` to port 0 or outgoing connection can take it before the server binds
//! it. `support/ports.rs` leases ports that nothing else is given.
//!
//! The check reads the source text: it knows the shapes such a helper takes, and
//! a listener that stays bound (a mock server), is returned or is moved into
//! another value passes. It does not follow a listener into its new owner.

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

/// Splits `after`, the text behind a value, where the statement or block the
/// value is in ends. Returns what follows the value in its own expression,
/// without nested blocks, and the text from the `;` or `}` on.
fn split_statement(after: &str) -> (String, &str) {
    let mut chain = String::new();
    let mut in_chain = true;
    let (mut braces, mut parens) = (0, 0);
    for (at, c) in after.char_indices() {
        match c {
            ';' | '}' if braces == 0 => return (chain, &after[at..]),
            '{' => braces += 1,
            '}' => {
                braces -= 1;
                let next = &after[at + 1..];
                // `match value { .. } next()`: the block ended the statement.
                if braces == 0 && next.starts_with(is_word) && !next.starts_with("else") {
                    return (chain, next);
                }
            }
            _ if braces > 0 => {}
            '(' => parens += 1,
            ')' => parens -= 1,
            // The next argument, field or element is another value.
            ',' if parens <= 0 => in_chain = false,
            _ => {}
        }
        if in_chain && braces == 0 {
            chain.push(c);
        }
    }
    (chain, "")
}

/// The text before the `{` of the block that is open at the end of `before`.
fn before_block(before: &str) -> Option<&str> {
    let mut depth = 1;
    let open = before.rfind(|c| {
        depth += i32::from(c == '}') - i32::from(c == '{');
        depth == 0
    })?;
    Some(&before[..open])
}

/// The variable a statement that starts with `statement` binds, if it is one
/// plain name: `let l=`, `let mut l:T=` or `let Ok(l)=`.
fn bound_name(statement: &str) -> Option<&str> {
    let pattern = statement.strip_prefix("let ")?;
    let pattern = pattern.strip_prefix("Ok(").unwrap_or(pattern);
    let pattern = pattern.strip_prefix("mut ").unwrap_or(pattern);
    let end = pattern.find(|c| !is_word(c))?;
    (end > 0 && pattern[end..].starts_with(['=', ':', ')'])).then_some(&pattern[..end])
}

/// What follows `value.local_addr()`, or the same for each listener of a
/// collection, if `text` is what follows `value`.
fn after_local_addr(text: &str) -> Option<&str> {
    let text = match text.strip_prefix(".iter().map(|") {
        Some(closure) => closure.split_once('|')?.1.trim_start_matches(is_word),
        None => text,
    };
    text.strip_prefix(".local_addr()")
}

/// Why the listener bound to port 0 between `before` and `after` does not stay
/// bound while its port number is in use, or `None` if it does. A listener that
/// is returned or moved into another value has an owner and passes.
fn released(mut before: &str, mut after: &str) -> Option<&'static str> {
    // Follow the value out of the blocks it is the result of, to its variable.
    let (name, rest) = loop {
        let (chain, rest) = split_statement(after);
        if chain.contains("local_addr") {
            return Some("only the address of a temporary listener is kept");
        }
        let statement = &before[before.rfind([';', '{', '}']).map_or(0, |at| at + 1)..];
        if let Some(name) = bound_name(statement) {
            break (name, rest);
        }
        after = rest.strip_prefix('}')?;
        before = before_block(before)?;
        let head = &before[before.rfind([';', '{', '}']).map_or(0, |at| at + 1)..];
        if word_offsets(head, "fn").next().is_some() {
            return None; // Returned to the caller.
        }
    };

    // The rest of the function that binds it.
    let body = &rest[..rest.find("fn ").unwrap_or(rest.len())];
    if body.contains(&format!("drop({name})")) {
        return Some("the listener is dropped");
    }
    let mut used = false;
    let mut extracted = false;
    let mut returned = false;
    for at in word_offsets(body, name) {
        match after_local_addr(&body[at + name.len()..]) {
            Some(tail) => {
                extracted = true;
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
    (extracted && !used && (returned || !in_test))
        .then_some("only the port number outlives the listener")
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
        // Held in a block, a typed `let` or a `let`-`else`, then released.
        "fn f() -> u16 {
            let l = { TcpListener::bind(\"127.0.0.1:0\").unwrap() };
            l.local_addr().unwrap().port()
        }",
        "fn f() -> u16 {
            let port = { TcpListener::bind(\"127.0.0.1:0\").unwrap() }
                .local_addr().unwrap().port();
            port
        }",
        "fn f() -> u16 {
            let l: TcpListener = TcpListener::bind(\"127.0.0.1:0\").unwrap();
            l.local_addr().unwrap().port()
        }",
        "fn f() -> u16 {
            let Ok(l) = TcpListener::bind(\"127.0.0.1:0\") else { panic!() };
            l.local_addr().unwrap().port()
        }",
        "fn f() -> u16 {
            TcpListener::bind(\"127.0.0.1:0\")
                .unwrap_or_else(|e| { panic!(\"{e}\") })
                .local_addr().unwrap().port()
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
        // Returned to the caller, still bound.
        "fn listener() -> TcpListener { TcpListener::bind(\"127.0.0.1:0\").unwrap() }
        fn port(l: &TcpListener) -> u16 { l.local_addr().unwrap().port() }",
        "fn listener() -> TcpListener {
            prepare();
            if v6() { bind_v6() } else { TcpListener::bind(\"127.0.0.1:0\").unwrap() }
        }",
        "fn new() -> Mock {
            Mock { listener: TcpListener::bind(\"127.0.0.1:0\").unwrap(), hits: 0 }
        }",
        // Bound in a block, then moved into a server.
        "fn start() -> u16 {
            let listener = { TcpListener::bind(\"127.0.0.1:0\").unwrap() };
            let port = listener.local_addr().unwrap().port();
            std::thread::spawn(move || serve(listener));
            port
        }",
        "fn start() -> u16 {
            let listener: TcpListener = TcpListener::bind(\"127.0.0.1:0\").unwrap();
            let port = listener.local_addr().unwrap().port();
            std::thread::spawn(move || serve(listener));
            port
        }",
        // Moved straight into its owner.
        "fn start() -> Mock { Mock::serve(TcpListener::bind(\"127.0.0.1:0\").unwrap()) }",
        "fn start(other: &TcpListener) {
            let _mock = Mock::serve(
                TcpListener::bind(\"127.0.0.1:0\").unwrap(),
                other.local_addr().unwrap(),
            );
        }",
        "fn start() {
            for s in TcpListener::bind(\"127.0.0.1:0\").unwrap().incoming() { serve(s); }
            log(other.local_addr());
        }",
        "fn start() -> Vec<Mock> {
            let held: Vec<_> = (0..3)
                .map(|_| TcpListener::bind(\"127.0.0.1:0\").unwrap())
                .collect();
            held.into_iter().map(Mock::serve).collect()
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
