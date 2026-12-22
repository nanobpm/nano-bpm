//! Drift guard for `docs/camunda-compatibility.md` (#2712, re-homed here from the
//! optimization plane's registry test in #3608).
//!
//! The document's "Engine element-kind index" (between the
//! `element-kinds:begin/end` markers) must list exactly the variants of
//! [`nanobpmn_engine_core::ElementKind`], each as its lowerCamelCase keyword
//! (`ServiceTask` → `serviceTask`). The variant list is derived from the enum's
//! own source, so a new element kind cannot land without the compatibility
//! document saying how it is supported.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::BTreeSet;

const MODEL_SRC: &str = include_str!("../src/model.rs");
const DOC: &str = include_str!("../../docs/camunda-compatibility.md");

/// Variants documented under another kind's row rather than their own:
/// an agent task is a `serviceTask` on the wire (its row in the doc says so).
const ALIASES: &[(&str, &str)] = &[("AgentTask", "serviceTask")];

/// The variant names of `pub enum ElementKind`, read from `model.rs`.
fn element_kind_variants() -> Vec<String> {
    let start = MODEL_SRC
        .find("pub enum ElementKind {")
        .expect("pub enum ElementKind in model.rs");
    let body = &MODEL_SRC[start..];
    let end = body.find("\n}").expect("end of enum ElementKind");
    let mut variants = Vec::new();
    for line in body[..end].lines().skip(1) {
        // Variants sit at exactly one indentation level; fields, doc comments
        // and attributes are either deeper or start with `/` / `#`.
        let Some(rest) = line.strip_prefix("    ") else {
            continue;
        };
        if rest.starts_with(' ') {
            continue;
        }
        let name: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric())
            .collect();
        if name.chars().next().is_some_and(|c| c.is_ascii_uppercase()) {
            variants.push(name);
        }
    }
    variants
}

fn keyword(variant: &str) -> String {
    if let Some((_, kw)) = ALIASES.iter().find(|(v, _)| *v == variant) {
        return (*kw).to_string();
    }
    let mut chars = variant.chars();
    match chars.next() {
        Some(first) => first.to_ascii_lowercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}

fn documented_kinds() -> Vec<String> {
    let begin = DOC
        .find("<!-- element-kinds:begin -->")
        .expect("element-kinds:begin marker");
    let end = DOC
        .find("<!-- element-kinds:end -->")
        .expect("element-kinds:end marker");
    assert!(begin < end, "element-kinds markers out of order");
    let mut documented = Vec::new();
    for line in DOC[begin..end].lines() {
        // Table rows look like "| `keyword` | BPMN construct |"; the header and
        // separator rows have no backticked first cell.
        let Some(first) = line
            .trim()
            .strip_prefix('|')
            .and_then(|r| r.split('|').next())
        else {
            continue;
        };
        if let Some(kw) = first
            .trim()
            .strip_prefix('`')
            .and_then(|c| c.strip_suffix('`'))
        {
            documented.push(kw.to_string());
        }
    }
    documented
}

#[test]
fn variant_parser_sees_the_whole_enum() {
    let variants = element_kind_variants();
    // Guard the parser itself: a formatting change that hides variants must
    // fail loudly, not shrink the checked set.
    for known in ["StartEvent", "ServiceTask", "UserTask", "AgentTask"] {
        assert!(
            variants.iter().any(|v| v == known),
            "{known} not parsed from ElementKind: {variants:?}"
        );
    }
    assert!(
        variants.len() >= 38,
        "only {} variants parsed",
        variants.len()
    );
}

#[test]
fn compatibility_doc_lists_every_element_kind() {
    let documented = documented_kinds();
    let doc_set: BTreeSet<&str> = documented.iter().map(String::as_str).collect();
    assert_eq!(
        doc_set.len(),
        documented.len(),
        "duplicate kind in the doc index"
    );
    let engine: BTreeSet<String> = element_kind_variants().iter().map(|v| keyword(v)).collect();
    let engine: BTreeSet<&str> = engine.iter().map(String::as_str).collect();
    let missing: Vec<_> = engine.difference(&doc_set).collect();
    let unknown: Vec<_> = doc_set.difference(&engine).collect();
    assert!(
        missing.is_empty() && unknown.is_empty(),
        "docs/camunda-compatibility.md element-kind index drifted from ElementKind: \
         missing from doc {missing:?}, not an ElementKind {unknown:?}"
    );
}
