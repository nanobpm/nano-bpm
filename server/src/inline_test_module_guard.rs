//! #2868 / #3379 guard (ADR 0064 phase 4): `server/src/main.rs` contains no
//! inline `#[cfg(test)]` modules, of any size. Tests for `main.rs` go in a
//! sibling file: declare `#[cfg(test)] mod x;` in `main.rs` and put the code
//! in `server/src/x.rs` (a module nested in an inline `mod outer { … }` goes
//! in `server/src/outer/x.rs`). This keeps `main.rs` navigable, keeps test
//! edits out of the production file, and leaves no size limit to cross
//! partway through a PR.

/// An inline `#[cfg(test)]` module found in a source file.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct InlineTestModule {
    name: String,
    /// 1-based line of the `mod name {` header.
    pub(crate) line: usize,
    /// Lines from the `mod name {` header to its closing brace, inclusive.
    pub(crate) len: usize,
}

/// Whether `line` is a `#[cfg(...)]` attribute whose predicate mentions the
/// `test` token — `cfg(test)`, `cfg(all(test, ...))`, `cfg(any(..., test))`.
fn is_test_cfg(line: &str) -> bool {
    let Some(pred) = line
        .trim()
        .strip_prefix("#[cfg(")
        .and_then(|r| r.strip_suffix(")]"))
    else {
        return false;
    };
    pred.split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .any(|tok| tok == "test")
}

/// Every inline (`mod name {`) module annotated `#[cfg(test)]` in `src`, at
/// any nesting depth. The module ends at the first `}` line with the same
/// indentation as its header (rustfmt-formatted source).
pub(crate) fn inline_test_modules(src: &str) -> Vec<InlineTestModule> {
    let lines: Vec<&str> = src.lines().collect();
    let mut found = Vec::new();
    let mut i = 0usize;
    while i < lines.len() {
        if !is_test_cfg(lines[i]) {
            i += 1;
            continue;
        }
        // Skip further attributes / doc comments between `#[cfg(test)]` and the item.
        let mut j = i + 1;
        while j < lines.len() {
            let t = lines[j].trim_start();
            if t.starts_with("#[") || t.starts_with("///") {
                j += 1;
            } else {
                break;
            }
        }
        i += 1;
        let Some(header) = lines.get(j) else { continue };
        let trimmed = header.trim_start();
        let indent = &header[..header.len() - trimmed.len()];
        let decl = trimmed
            .strip_prefix("pub(crate) ")
            .or_else(|| trimmed.strip_prefix("pub "))
            .unwrap_or(trimmed);
        let Some(rest) = decl.strip_prefix("mod ") else {
            continue;
        };
        let rest = rest.trim_end();
        if rest.ends_with(';') {
            continue; // out-of-line `mod name;`
        }
        let Some((name, after)) = rest.split_once('{') else {
            continue;
        };
        if !after.trim().is_empty() {
            // Opened and closed on one line: `mod name {}` / `mod name { ... }`.
            found.push(InlineTestModule {
                name: name.trim().to_string(),
                line: j + 1,
                len: 1,
            });
            continue;
        }
        let close = format!("{indent}}}");
        let mut k = j + 1;
        while k < lines.len() && lines[k] != close {
            k += 1;
        }
        found.push(InlineTestModule {
            name: name.trim().to_string(),
            line: j + 1,
            len: k.min(lines.len().saturating_sub(1)) + 1 - j,
        });
    }
    found
}

fn main_rs_rule_message(offenders: &[InlineTestModule]) -> String {
    format!(
        "server/src/main.rs must not contain inline #[cfg(test)] modules; found {offenders:?}. \
         Tests for main.rs go in a sibling file: replace each `mod <name> {{ ... }}` with \
         `#[cfg(test)] mod <name>;` and move the body to server/src/<name>.rs \
         (ADR 0064 phase 4, #2868, #3379)."
    )
}

#[test]
fn main_rs_has_no_inline_test_modules() {
    let offenders = inline_test_modules(include_str!("main.rs"));
    assert!(offenders.is_empty(), "{}", main_rs_rule_message(&offenders));
}

#[test]
fn guard_flags_a_one_line_inline_module() {
    let src = "fn prod() {}\n\n#[cfg(test)]\nmod tiny_tests {}\n";
    // A single-line `mod x {}` has no `{` line end; the guard must still see it.
    assert_eq!(
        inline_test_modules(src),
        vec![InlineTestModule {
            name: "tiny_tests".to_string(),
            line: 4,
            len: 1,
        }]
    );
}

#[test]
fn guard_flags_a_short_multi_line_inline_module() {
    let src = "fn prod() {}\n\n#[cfg(test)]\nmod small_tests {\n    #[test]\n    fn t() {}\n}\n";
    assert_eq!(
        inline_test_modules(src),
        vec![InlineTestModule {
            name: "small_tests".to_string(),
            line: 4,
            len: 4,
        }]
    );
}

#[test]
fn guard_ignores_out_of_line_modules_and_flags_nested_ones() {
    let src = "#[cfg(test)]\nmod elsewhere;\n#[cfg(test)]\npub(crate) mod also_elsewhere;\n\nmod prod {\n    #[cfg(test)]\n    mod out_of_line;\n    #[cfg(test)]\n    #[allow(dead_code)]\n    mod tests {\n        fn f() {}\n    }\n}\n";
    let found = inline_test_modules(src);
    assert_eq!(
        found,
        vec![InlineTestModule {
            name: "tests".to_string(),
            line: 11,
            len: 3,
        }]
    );
}

#[test]
fn guard_ignores_non_test_inline_modules() {
    let src = "mod prod {\n    fn f() {}\n}\n#[cfg(feature = \"console\")]\nmod console {\n}\n";
    assert!(inline_test_modules(src).is_empty());
}

#[test]
fn guard_recognises_compound_test_cfgs() {
    assert!(is_test_cfg("#[cfg(test)]"));
    assert!(is_test_cfg("    #[cfg(all(test, feature = \"console\"))]"));
    assert!(is_test_cfg("#[cfg(any(unix, test))]"));
    assert!(!is_test_cfg("#[cfg(feature = \"test_utils\")]"));
    assert!(!is_test_cfg("#[cfg(feature = \"console\")]"));
    let src = "#[cfg(all(test, feature = \"console\"))]\nmod c_tests {\n}\n";
    assert_eq!(inline_test_modules(src).len(), 1);
}
