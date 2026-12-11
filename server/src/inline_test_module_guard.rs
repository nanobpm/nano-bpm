//! #2868 guard (ADR 0064 phase 4): `server/src/main.rs` must not grow large
//! inline `#[cfg(test)]` modules again. Test suites live in sibling files
//! (`#[cfg(test)] mod x;` + `server/src/x.rs`) so `main.rs` stays navigable
//! and test edits do not churn the production file. Small pure-function
//! suites (at most [`MAX_INLINE_TEST_MODULE_LINES`] lines) may stay inline.

/// Longest inline `#[cfg(test)]` module body (`mod x {` … `}` inclusive)
/// allowed in `main.rs`.
const MAX_INLINE_TEST_MODULE_LINES: usize = 100;

/// An inline `#[cfg(test)]` module found in a source file.
#[derive(Debug, PartialEq, Eq)]
struct InlineTestModule {
    name: String,
    /// 1-based line of the `mod name {` header.
    line: usize,
    /// Lines from the `mod name {` header to its closing brace, inclusive.
    len: usize,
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
fn inline_test_modules(src: &str) -> Vec<InlineTestModule> {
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
        let Some(name) = rest.trim_end().strip_suffix('{') else {
            continue;
        };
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

/// The inline test modules in `src` longer than the limit.
fn oversized_inline_test_modules(src: &str) -> Vec<InlineTestModule> {
    inline_test_modules(src)
        .into_iter()
        .filter(|m| m.len > MAX_INLINE_TEST_MODULE_LINES)
        .collect()
}

fn module_of(lines: usize) -> String {
    let mut s = String::from("fn prod() {}\n\n#[cfg(test)]\nmod big_tests {\n");
    for n in 0..lines.saturating_sub(2) {
        s.push_str(&format!("    // line {n}\n"));
    }
    s.push_str("}\n");
    s
}

#[test]
fn main_rs_has_no_oversized_inline_test_modules() {
    let offenders = oversized_inline_test_modules(include_str!("main.rs"));
    assert!(
        offenders.is_empty(),
        "server/src/main.rs has inline #[cfg(test)] modules longer than \
         {MAX_INLINE_TEST_MODULE_LINES} lines: {offenders:?}. Put each in its own \
         file: replace the body with `#[cfg(test)] mod <name>;` and move the code \
         verbatim to server/src/<name>.rs (ADR 0064 phase 4, #2868)."
    );
}

#[test]
fn guard_flags_a_module_over_the_limit() {
    let src = module_of(MAX_INLINE_TEST_MODULE_LINES + 1);
    assert_eq!(
        oversized_inline_test_modules(&src),
        vec![InlineTestModule {
            name: "big_tests".to_string(),
            line: 4,
            len: MAX_INLINE_TEST_MODULE_LINES + 1,
        }]
    );
}

#[test]
fn guard_accepts_a_module_at_the_limit() {
    let src = module_of(MAX_INLINE_TEST_MODULE_LINES);
    assert_eq!(inline_test_modules(&src).len(), 1);
    assert!(oversized_inline_test_modules(&src).is_empty());
}

#[test]
fn guard_ignores_out_of_line_modules_and_flags_nested_ones() {
    let mut src = String::from(
        "#[cfg(test)]\nmod elsewhere;\n\nmod prod {\n    #[cfg(test)]\n    #[allow(dead_code)]\n    mod tests {\n",
    );
    for _ in 0..MAX_INLINE_TEST_MODULE_LINES {
        src.push_str("        fn f() {}\n");
    }
    src.push_str("    }\n}\n");
    let found = oversized_inline_test_modules(&src);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].name, "tests");
    assert_eq!(found[0].line, 7);
    assert_eq!(found[0].len, MAX_INLINE_TEST_MODULE_LINES + 2);
}

#[test]
fn guard_recognises_compound_test_cfgs() {
    assert!(is_test_cfg("#[cfg(test)]"));
    assert!(is_test_cfg("    #[cfg(all(test, feature = \"console\"))]"));
    assert!(is_test_cfg("#[cfg(any(unix, test))]"));
    assert!(!is_test_cfg("#[cfg(feature = \"test_utils\")]"));
    assert!(!is_test_cfg("#[cfg(feature = \"console\")]"));
    let src = module_of(MAX_INLINE_TEST_MODULE_LINES + 1)
        .replace("#[cfg(test)]", "#[cfg(all(test, feature = \"console\"))]");
    assert_eq!(oversized_inline_test_modules(&src).len(), 1);
}
