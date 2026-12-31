//! Request-field coverage guard (#1291).
//!
//! Every re-sync of the vendored Camunda spec (`spec/`) can add request fields
//! to operations Nano already serves. The generator happily deserializes them.
//! This guard makes every such field an explicit
//! decision: it derives the set of `Schema.property` pairs reachable from the
//! request body of every served operation (the `OVERRIDES` table in
//! `scripts/gen-stub-server.py` - the single source of which operations are
//! wired to the engine) and requires it to equal the checked-in manifest
//! `spec-patches/request-fields.txt`.
//!
//! The derivation reads the spec exactly as the gateway *serves* it by reading
//! the **preprocessed** spec tree under `build/spec/` - the output of
//! `scripts/preprocess-spec.py` (sanitized, with `spec-patches/patches.yaml`
//! applied) that the `rust-axum` generator consumes to produce the served
//! `generated/` crate. That preprocessor is the *single source of truth* for
//! patch application: the guard reads its output and does **not** re-implement
//! the patch language. (An earlier version mirrored `preprocess-spec.py`'s
//! `merge`/`append`/`remove` in Rust; the two implementations were a duplicate
//! source of truth that drifted repeatedly - exactly the drift surface this
//! guard exists to prevent elsewhere.) A nano extension added only by a patch -
//! e.g. the `lastUpdateTime` job sort value, or the deprecated `leaseToken` /
//! `jobLease` aliases - is already baked into `build/spec/`, so it is triaged
//! here automatically; a bare, unpatched `spec/` would blind the guard to
//! exactly those fields.
//!
//! `build/spec/` is a git-ignored codegen artifact produced by `make generate`
//! alongside the `generated/` crate the server compiles against. Because this
//! test lives in a crate that compiles against `generated/`, whenever it can
//! build, `build/spec/` exists and is exactly as fresh as the served code. Run
//! `make generate` first if it is absent.
//!
//! Manifest lines are `Schema.property`, optionally followed by
//! `unhonoured #<issue>` for a field Nano accepts but does not act on yet.
//! A new upstream field fails the guard until it is triaged into the manifest
//! (implemented, or recorded as unhonoured with a tracking issue); a field
//! upstream removed fails it as stale. Regenerate the field list (preserving
//! annotations) with - first `make generate` so `build/spec/` reflects the
//! current `spec/` + `spec-patches/`, then:
//!
//! ```text
//! make generate
//! UPDATE_REQUEST_FIELDS=1 cargo nextest run -p nanobpm-gateway-rest-server request_field
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use serde_yaml::Value;

pub(crate) fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("server/ has a parent")
        .to_path_buf()
}

/// The preprocessed spec tree the generator consumes (`build/spec/`, the output
/// of `scripts/preprocess-spec.py` - sanitized, with `spec-patches/patches.yaml`
/// applied). This is a git-ignored codegen artifact produced by `make generate`
/// alongside the `generated/` crate the server compiles against, so it is
/// present (and as fresh as the served code) whenever this test can build. Fail
/// loud with an actionable message if it is missing rather than silently falling
/// back to the unpatched `spec/` (which would blind the guard to patch-added
/// request surface - a drift surface between the guarded spec and the served
/// one).
fn build_spec_dir() -> PathBuf {
    let dir = repo_root().join("build/spec");
    assert!(
        dir.join("rest-api.yaml").is_file(),
        "preprocessed spec not found at {} - run `make generate` first (it writes \
         build/spec/ via scripts/preprocess-spec.py, the single source of truth \
         for patch application)",
        dir.display()
    );
    dir
}

/// `camelCase` / `PascalCase` -> `snake_case`, matching the generator's
/// operation method names (`completeJob` -> `complete_job`,
/// `getProcessDefinitionXML` -> `get_process_definition_xml`).
fn snake(s: &str) -> String {
    let chars: Vec<char> = s.chars().collect();
    let mut out = String::new();
    for (i, &c) in chars.iter().enumerate() {
        if c.is_ascii_uppercase() && i > 0 {
            let prev = chars[i - 1];
            let next_lower = chars.get(i + 1).is_some_and(|n| n.is_ascii_lowercase());
            if prev.is_ascii_lowercase()
                || prev.is_ascii_digit()
                || (prev.is_ascii_uppercase() && next_lower)
            {
                out.push('_');
            }
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

/// Served operation method names, parsed from the `OVERRIDES` keys
/// `("module", "method"):` in `scripts/gen-stub-server.py`.
fn served_operations() -> BTreeSet<String> {
    let src = std::fs::read_to_string(repo_root().join("scripts/gen-stub-server.py"))
        .expect("read gen-stub-server.py");
    let mut ops = BTreeSet::new();
    for line in src.lines() {
        let t = line.trim_start();
        if !t.starts_with("(\"") {
            continue;
        }
        let parts: Vec<&str> = t.split('"').collect();
        // ( "module" , "method" ): ...
        if parts.len() > 4 && parts[4].starts_with("):") {
            ops.insert(parts[3].to_string());
        }
    }
    assert!(ops.len() > 50, "parsed too few OVERRIDES ({})", ops.len());
    ops
}

/// Lazily-loaded multi-file spec with cross-file `$ref` resolution. Files are
/// read from the preprocessed `build/spec/` tree (patches already applied by
/// `scripts/preprocess-spec.py`), so the derived field set matches the spec the
/// gateway actually serves (see module docs).
struct Spec {
    dir: PathBuf,
    files: BTreeMap<String, Value>,
}

impl Spec {
    fn file(&mut self, name: &str) -> &Value {
        if !self.files.contains_key(name) {
            let path = self.dir.join(name);
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            let doc: Value = serde_yaml::from_str(&text)
                .unwrap_or_else(|e| panic!("parse {}: {e}", path.display()));
            self.files.insert(name.to_string(), doc);
        }
        self.files.get(name).expect("file just inserted")
    }

    /// Resolves `file.yaml#/a/b` (or `#/a/b` relative to `cur`) to
    /// `(value, file, last path segment)`.
    fn resolve(&mut self, reference: &str, cur: &str) -> (Value, String, String) {
        let (file, frag) = reference.split_once('#').expect("$ref has a fragment");
        let file = if file.is_empty() {
            cur.to_string()
        } else {
            file.to_string()
        };
        let mut node = self.file(&file).clone();
        let mut last = String::new();
        for seg in frag.trim_start_matches('/').split('/') {
            let seg = seg.replace("~1", "/").replace("~0", "~");
            node = node
                .get(seg.as_str())
                .unwrap_or_else(|| panic!("dangling $ref {reference} from {cur}"))
                .clone();
            last = seg;
        }
        (node, file, last)
    }
}

/// Records every `Schema.property` reachable from `node`. Named (`$ref`)
/// schemas are visited once, so a shared schema is listed under its own name;
/// inline nested objects are named by their dotted parent path.
fn walk(
    spec: &mut Spec,
    node: &Value,
    cur: &str,
    name: &str,
    fields: &mut BTreeSet<String>,
    visited: &mut BTreeSet<(String, String)>,
) {
    if let Some(reference) = node.get("$ref").and_then(Value::as_str) {
        let (target, file, schema) = spec.resolve(reference, cur);
        if visited.insert((file.clone(), schema.clone())) {
            walk(spec, &target, &file, &schema, fields, visited);
        }
        return;
    }
    if !node.is_mapping() {
        return;
    }
    for key in ["allOf", "oneOf", "anyOf"] {
        if let Some(list) = node.get(key).and_then(Value::as_sequence) {
            for sub in list.clone() {
                walk(spec, &sub, cur, name, fields, visited);
            }
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(sub) = node.get(key).filter(|v| v.is_mapping()).cloned() {
            walk(spec, &sub, cur, name, fields, visited);
        }
    }
    if let Some(props) = node.get("properties").and_then(Value::as_mapping) {
        for (prop, sub) in props.clone() {
            let prop = prop
                .as_str()
                .expect("property names are strings")
                .to_string();
            let path = format!("{name}.{prop}");
            fields.insert(path.clone());
            // A sort request's `field` values are request surface too: each is
            // listed as `Schema.field=value`, so an upstream-added sort value
            // cannot silently fall through a dispatcher's wildcard arm.
            if name.ends_with("SortRequest") && prop == "field" {
                let target = match sub.get("$ref").and_then(Value::as_str) {
                    Some(r) => spec.resolve(r, cur).0,
                    None => sub.clone(),
                };
                for value in target
                    .get("enum")
                    .and_then(Value::as_sequence)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    fields.insert(format!("{path}={value}"));
                }
            }
            walk(spec, &sub, cur, &path, fields, visited);
        }
    }
}

/// `(served operations missing from the spec, request fields of the served
/// operations present in it)`.
fn served_request_fields() -> (BTreeSet<String>, BTreeSet<String>) {
    let (missing, by_op) = served_request_fields_by_operation();
    (missing, by_op.into_values().flatten().collect())
}

/// `(served operations missing from the spec, served operation method name ->
/// the request fields reachable from its body)`. Each operation is walked with
/// its own `visited` set, so a schema shared by several operations is attributed
/// to every one of them.
pub(crate) fn served_request_fields_by_operation()
-> (BTreeSet<String>, BTreeMap<String, BTreeSet<String>>) {
    let served = served_operations();
    let mut spec = Spec {
        dir: build_spec_dir(),
        files: BTreeMap::new(),
    };
    let paths = spec
        .file("rest-api.yaml")
        .get("paths")
        .and_then(Value::as_mapping)
        .expect("rest-api.yaml has paths")
        .clone();
    let mut found = BTreeSet::new();
    let mut by_op: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (_, item) in paths {
        let (item, file) = match item.get("$ref").and_then(Value::as_str) {
            Some(r) => {
                let (v, f, _) = spec.resolve(r, "rest-api.yaml");
                (v, f)
            }
            None => (item.clone(), "rest-api.yaml".to_string()),
        };
        let Some(ops) = item.as_mapping() else {
            continue;
        };
        for (_, op) in ops.clone() {
            let Some(op_id) = op.get("operationId").and_then(Value::as_str) else {
                continue;
            };
            if !served.contains(&snake(op_id)) {
                continue;
            }
            found.insert(snake(op_id));
            let mut body = op.get("requestBody").cloned();
            let mut body_file = file.clone();
            if let Some(r) = body
                .as_ref()
                .and_then(|b| b.get("$ref"))
                .and_then(Value::as_str)
            {
                let (v, f, _) = spec.resolve(r, &file);
                body = Some(v);
                body_file = f;
            }
            let Some(content) = body
                .as_ref()
                .and_then(|b| b.get("content"))
                .and_then(Value::as_mapping)
            else {
                continue;
            };
            let fields = by_op.entry(snake(op_id)).or_default();
            let mut visited = BTreeSet::new();
            for (_, media) in content.clone() {
                if let Some(schema) = media.get("schema") {
                    let name = format!("{op_id}Body");
                    walk(&mut spec, schema, &body_file, &name, fields, &mut visited);
                }
            }
        }
    }
    let missing = served.difference(&found).cloned().collect();
    (missing, by_op)
}

const MANIFEST: &str = "spec-patches/request-fields.txt";

const MANIFEST_HEADER: &str = "\
# Request fields of every served operation (derived from spec/ + the OVERRIDES
# table in scripts/gen-stub-server.py). Guarded by
# server/src/request_field_guard.rs - see its module docs. One `Schema.property`
# per line; append `unhonoured #<issue>` to a field Nano accepts but ignores.
";

/// Manifest entries: field -> optional annotation (`unhonoured #NNNN`).
fn read_manifest() -> BTreeMap<String, Option<String>> {
    let text = std::fs::read_to_string(repo_root().join(MANIFEST)).unwrap_or_default();
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| match l.split_once(char::is_whitespace) {
            Some((field, note)) => (field.to_string(), Some(note.trim().to_string())),
            None => (l.to_string(), None),
        })
        .collect()
}

#[test]
fn request_fields_of_served_operations_are_all_triaged() {
    let (missing, fields) = served_request_fields();
    let mut manifest = read_manifest();

    if std::env::var_os("UPDATE_REQUEST_FIELDS").is_some() {
        manifest.retain(|f, _| fields.contains(f));
        let mut out = MANIFEST_HEADER.to_string();
        for field in &fields {
            out.push_str(field);
            if let Some(Some(note)) = manifest.get(field) {
                out.push(' ');
                out.push_str(note);
            }
            out.push('\n');
        }
        std::fs::write(repo_root().join(MANIFEST), out).expect("write manifest");
        return;
    }

    // Every served operation must resolve to a spec operation, so a typo'd or
    // renamed OVERRIDES key cannot silently hide an operation from the guard.
    assert_eq!(
        missing,
        BTreeSet::new(),
        "served operations not found in spec/ - fix OVERRIDES or the guard"
    );

    let listed: BTreeSet<String> = manifest.keys().cloned().collect();
    let untriaged: Vec<_> = fields.difference(&listed).collect();
    let stale: Vec<_> = listed.difference(&fields).collect();
    assert!(
        untriaged.is_empty() && stale.is_empty(),
        "{MANIFEST} is out of date with spec/.\n\
         New request fields (implement them, or record `unhonoured #<issue>`): {untriaged:#?}\n\
         Fields no longer in the spec: {stale:#?}\n\
         Regenerate with UPDATE_REQUEST_FIELDS=1, then triage every new line."
    );
    for (field, note) in &manifest {
        if let Some(note) = note {
            let ok = note
                .strip_prefix("unhonoured #")
                .is_some_and(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()));
            assert!(
                ok,
                "{field}: annotation must be `unhonoured #<issue>`, got `{note}`"
            );
        }
    }
}

/// The paging calls that end a sort dispatcher, as the prefix of the callee's
/// name: `query::paginate` also covers `paginate_pinned`, `paginate_seek`, ….
const PAGING_CALLS: [&str; 2] = ["query::paginate", "offset_page"];

/// The fns that read a request's sort list but neither page it nor hold its
/// dispatcher: `(schema, enclosing fn, the accessor whose arms sort the rows)`.
/// The accessor alone is checked, not the fn's own text. A fn that does not
/// page and is not listed here fails the guard, as does an entry nothing needs.
const SORT_HAND_OFFS: &[(&str, &str, &str)] = &[
    // The unfiltered window defers every other sort to the general pipeline.
    (
        "ProcessInstanceSearchQuerySortRequest",
        "unfiltered_store_window",
        "process_instance_sort_val",
    ),
    // Query-layer fronts: a sort the layer does not serve falls back to the
    // in-memory pipeline, which sorts by the accessor.
    (
        "ProcessInstanceSearchQuerySortRequest",
        "search_process_instances_impl",
        "process_instance_sort_val",
    ),
    // Shared by the empty restricted page and the search itself.
    (
        "ElementInstanceWaitStateQuerySortRequest",
        "wait_state_sort",
        "wait_state_sort_field",
    ),
    (
        "ElementInstanceSearchQuerySortRequest",
        "search_element_instances_blocking",
        "element_instance_sort_val",
    ),
    (
        "IncidentSearchQuerySortRequest",
        "sort_list",
        "incident_sort_val",
    ),
    (
        "UserTaskSearchQuerySortRequest",
        "sort_list",
        "user_task_sort_val",
    ),
    (
        "VariableSearchQuerySortRequest",
        "sort_list",
        "variable_sort_val",
    ),
    (
        "ResourceSearchQuerySortRequest",
        "sort",
        "resource_sort_val",
    ),
    (
        "AuditLogSearchQuerySortRequest",
        "sort",
        "audit_log_sort_val",
    ),
    // Both the walked and the in-memory page sort by the accessor.
    (
        "MessageSubscriptionSearchQuerySortRequest",
        "search_message_subscriptions_impl",
        "msg_sub_sort_val",
    ),
    (
        "CorrelatedMessageSubscriptionSearchQuerySortRequest",
        "search_correlated_message_subscriptions_impl",
        "corr_sort_val",
    ),
];

/// The end of the fn whose definition is on the line containing `at`: past its
/// closing `}` at the definition's indentation, or past the line itself for a
/// one-line fn or a bodiless declaration. `None` if it never closes.
fn fn_end(text: &str, at: usize) -> Option<usize> {
    let line_start = text[..at].rfind('\n').map_or(0, |p| p + 1);
    let line_end = text[at..].find('\n').map_or(text.len(), |p| at + p);
    let line = &text[line_start..line_end];
    if line.ends_with(['}', ';']) {
        return Some(line_end);
    }
    let indent: String = line.chars().take_while(|c| *c == ' ').collect();
    let close = format!("\n{indent}}}\n");
    text[at..].find(&close).map(|e| at + e + close.len())
}

/// The name and end offset of the innermost fn enclosing `at`.
fn enclosing_fn(text: &str, at: usize) -> Option<(&str, usize)> {
    let mut line_end = at;
    loop {
        let line_start = text[..line_end].rfind('\n').map_or(0, |p| p + 1);
        let line = &text[line_start..line_end];
        if let Some((head, tail)) = line.split_once("fn ")
            && head.split_whitespace().all(|word| {
                matches!(word, "pub" | "const" | "async" | "unsafe") || word.starts_with("pub(")
            })
            && let Some(end) = fn_end(text, line_start)
            && end > at
        {
            let name = tail
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .next()
                .unwrap_or_default();
            return Some((name, end));
        }
        line_end = line_start.checked_sub(1)?;
    }
}

/// The offset of the first [`PAGING_CALLS`] call in `code`.
fn first_paging_call(code: &str) -> Option<usize> {
    PAGING_CALLS
        .iter()
        .flat_map(|call| code.match_indices(call))
        .filter(|(i, call)| {
            code[i + call.len()..]
                .trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_')
                .starts_with('(')
        })
        .map(|(i, _)| i)
        .min()
}

/// The source text of every sort dispatcher for `schema` in `source`: from
/// each `models::<schema>| (r.field…` extractor up to the following paging
/// call ([`PAGING_CALLS`]) in the same fn, plus the body of any named accessor
/// fn the window delegates to (e.g. `job_sort_val`). An extractor whose fn does
/// not page must be one of `hand_offs`, and is then represented by its
/// accessor; anything else is an error, because a window with no known end
/// would take in other handlers' arms (#4945).
fn sort_dispatcher_sources(
    source: &str,
    schema: &str,
    hand_offs: &[(&str, &str, &str)],
) -> Result<Vec<String>, String> {
    let needle = format!("models::{schema}|");
    source
        .match_indices(&needle)
        .map(|(at, _)| {
            let (name, fn_end) = enclosing_fn(source, at)
                .ok_or_else(|| format!("{schema}: no fn encloses the sort extractor"))?;
            let body = &source[at..fn_end];
            let window = if let Some(end) = first_paging_call(body) {
                body[..end].to_string()
            } else if let Some((_, _, accessor)) = hand_offs
                .iter()
                .find(|(s, f, _)| *s == schema && *f == name)
            {
                (*accessor).to_string()
            } else {
                return Err(format!(
                    "{schema}: `{name}` reads the sort list but makes no known paging call - \
                     add its paging helper to PAGING_CALLS, or the fn to SORT_HAND_OFFS"
                ));
            };
            follow_delegated_fns(source, window)
        })
        .collect()
}

/// `window` plus, transitively, the bodies of the named `*_sort_val` /
/// `*_sort_field` accessors it calls or passes as a fn pointer (e.g.
/// `job_sort_val`), and of the shared-crate search fn it falls back to
/// (`nanobpmn_search::<module>::<fn>(`), whose own dispatcher then supplies
/// the arms a layer-only front window does not spell.
fn follow_delegated_fns(source: &str, mut window: String) -> Result<String, String> {
    let mut followed = BTreeSet::new();
    loop {
        let pending: Vec<String> = delegated_fns(&window)
            .into_iter()
            .filter(|name| !followed.contains(name))
            .collect();
        if pending.is_empty() {
            return Ok(window);
        }
        for name in pending {
            let start = source
                .find(&format!("fn {name}("))
                .or_else(|| source.find(&format!("fn {name}<")));
            if let Some(start) = start {
                let end = fn_end(source, start)
                    .ok_or_else(|| format!("`{name}`: no closing brace found"))?;
                window.push('\n');
                window.push_str(&source[start..end]);
            }
            followed.insert(name);
        }
    }
}

/// The fns a sort dispatcher window delegates to: every `*_sort_val` / `*_sort_field`
/// identifier (called or passed as a fn pointer) and every
/// `nanobpmn_search::<module>::<fn>` it calls.
fn delegated_fns(window: &str) -> BTreeSet<String> {
    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let ident_before = |i: usize| {
        let head = &window[..i];
        let start = head.rfind(|c: char| !is_ident(c)).map_or(0, |p| p + 1);
        head[start..].to_string()
    };
    let ident_after = |i: usize| {
        let tail = &window[i..];
        let end = tail.find(|c: char| !is_ident(c)).unwrap_or(tail.len());
        tail[..end].to_string()
    };
    let mut names = BTreeSet::new();
    for suffix in ["_sort_val", "_sort_field"] {
        for (i, _) in window.match_indices(suffix) {
            let next = window[i + suffix.len()..].chars().next();
            if next.is_none_or(|c| !is_ident(c)) {
                names.insert(format!("{}{suffix}", ident_before(i)));
            }
        }
    }
    for (i, m) in window.match_indices("nanobpmn_search::") {
        let module = ident_after(i + m.len());
        let after_module = i + m.len() + module.len();
        if window[after_module..].starts_with("::") {
            let name = ident_after(after_module + 2);
            if window[after_module + 2 + name.len()..].starts_with('(') {
                names.insert(name);
            }
        }
    }
    names.retain(|n| !n.is_empty() && n != "_sort_val" && n != "_sort_field");
    names
}

/// Two dispatchers sharing the `count` sort value, the first without its arm,
/// each paging with `paging` (#4945).
fn dispatchers_sharing_a_sort_value(paging: &str) -> String {
    format!(
        "impl S {{\n    fn by_error(&self) {{\n        \
         let sort = keys(|r: &models::ErrorSortRequest| (r.field.clone(), r.order));\n        \
         sort_items(&sort, |r, f| match f {{\n            \"message\" => r.message,\n            \
         _ => r.key,\n        }});\n        {paging}\n    }}\n\n    \
         fn by_definition(&self) {{\n        \
         let sort = keys(|r: &models::DefinitionSortRequest| (r.field.clone(), r.order));\n        \
         sort_items(&sort, |r, f| match f {{\n            \"count\" => r.count,\n            \
         _ => r.key,\n        }});\n        {paging}\n    }}\n}}\n"
    )
}

#[test]
fn a_sort_dispatcher_window_never_reaches_another_handlers_arms() {
    for paging in [
        "offset_page(items, page)",
        "query::paginate(items, page)",
        "query::paginate_pinned(items, page)",
        "query::paginate_seek(items, page)",
    ] {
        let source = dispatchers_sharing_a_sort_value(paging);
        let by_error = sort_dispatcher_sources(&source, "ErrorSortRequest", &[]).expect(paging);
        assert_eq!(by_error.len(), 1, "{paging}");
        assert!(by_error[0].contains("\"message\""), "{paging}");
        assert!(!by_error[0].contains("\"count\""), "{}", by_error[0]);
        let by_definition =
            sort_dispatcher_sources(&source, "DefinitionSortRequest", &[]).expect(paging);
        assert!(by_definition[0].contains("\"count\""), "{paging}");
    }
}

/// A paging helper the guard does not know is an error, not a longer window,
/// even when a later fn makes a known paging call.
#[test]
fn a_sort_dispatcher_with_an_unknown_paging_call_is_rejected() {
    let mut source = dispatchers_sharing_a_sort_value("new_pager(items, page)");
    source.push_str("fn later() {\n    offset_page(items, page)\n}\n");
    let err = sort_dispatcher_sources(&source, "ErrorSortRequest", &[]).expect_err("no boundary");
    assert!(err.contains("`by_error`"), "{err}");
}

/// A listed hand-off is checked against its accessor alone, whose window ends
/// with the accessor even when it is an indented (nested) fn.
#[test]
fn a_sort_hand_off_is_checked_against_its_accessor() {
    let mut source = dispatchers_sharing_a_sort_value("hand_off(sort)");
    source.push_str(
        "mod m {\n    fn error_sort_val(r: &R, f: &str) -> V {\n        \
         match f {\n            \"key\" => r.key,\n        }\n    }\n\n    \
         fn other() {\n        \"count\"\n    }\n}\n",
    );
    let hand_offs = [("ErrorSortRequest", "by_error", "error_sort_val")];
    let windows =
        sort_dispatcher_sources(&source, "ErrorSortRequest", &hand_offs).expect("hand-off");
    assert_eq!(windows.len(), 1);
    assert!(windows[0].contains("\"key\""), "{}", windows[0]);
    assert!(!windows[0].contains("\"message\""), "{}", windows[0]);
    assert!(!windows[0].contains("\"count\""), "{}", windows[0]);
}

#[test]
fn enclosing_fn_skips_fns_that_close_before_the_offset() {
    let source = "pub(crate) async fn outer() {\n    fn one_line() {}\n    \
                  fn nested() {\n        a;\n    }\n    here;\n}\nstatic X: u8 = there;\n";
    let at = |needle: &str| source.find(needle).expect(needle);
    let name = |needle: &str| enclosing_fn(source, at(needle)).map(|(name, _)| name);
    assert_eq!(name("a;"), Some("nested"));
    assert_eq!(name("here;"), Some("outer"));
    assert_eq!(name("there;"), None);
}

/// Every [`SORT_HAND_OFFS`] entry is still needed: without it, its schema has
/// an extractor the guard cannot bound.
#[test]
fn sort_hand_offs_are_all_needed() {
    let source = sort_dispatcher_corpus();
    let stale: Vec<_> = SORT_HAND_OFFS
        .iter()
        .filter(|entry| {
            let others: Vec<_> = SORT_HAND_OFFS
                .iter()
                .filter(|e| e != entry)
                .copied()
                .collect();
            sort_dispatcher_sources(&source, entry.0, &others).is_ok()
        })
        .collect();
    assert!(stale.is_empty(), "stale SORT_HAND_OFFS entries: {stale:#?}");
}

/// The text of every source file that can hold a sort dispatcher.
fn sort_dispatcher_corpus() -> String {
    // Sort dispatchers live in `main.rs` and, for operations shared with the
    // WASM read surface (#1883, #1898), in the `nano-search` crate - scan both,
    // every module of the shared crate (listed from disk, so a newly migrated
    // operation's module is scanned without editing this guard).
    let search_dir = repo_root().join("server/crates/nano-search/src");
    let mut sources: Vec<std::path::PathBuf> = std::fs::read_dir(&search_dir)
        .expect("read nano-search sources")
        .map(|e| e.expect("nano-search entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "rs"))
        .collect();
    // The per-family search handler modules (ADR 0073), also listed from
    // disk so a family's dispatcher is scanned wherever it lives.
    let family_dir = repo_root().join("server/src/search");
    sources.extend(
        std::fs::read_dir(&family_dir)
            .expect("read server/src/search")
            .map(|e| e.expect("server/src/search entry").path())
            .filter(|p| p.extension().is_some_and(|x| x == "rs")),
    );
    sources.sort();
    sources.insert(0, repo_root().join("server/src/main.rs"));
    // Handler modules that own their own sort dispatcher.
    sources.push(repo_root().join("server/src/global_task_listeners.rs"));
    sources
        .iter()
        .map(|p| std::fs::read_to_string(p).expect("read sort dispatcher source"))
        // REST handlers moved out of `main.rs` (#3380) stay under the guard.
        .chain(
            crate::rest::AREA_SOURCES
                .iter()
                .map(|(_, src)| (*src).to_owned()),
        )
        .collect::<Vec<_>>()
        .join("\n")
}

/// Defect-class guard (#1298): a sort `field` value that the manifest marks as
/// honoured (no `unhonoured #N` note) must have an explicit arm in its
/// endpoint's sort dispatcher. The dispatchers are stringly
/// `match field { … _ => key }` closures, so an unhandled value silently falls
/// through to entity-key order with a 200 — exactly the bug #1298 fixed for 60+
/// values. This makes a forgotten arm (or a dropped `unhonoured` marker without
/// an implementation) fail CI instead.
#[test]
fn honoured_sort_field_values_have_an_explicit_dispatcher_arm() {
    let source = sort_dispatcher_corpus();
    let mut unhandled = Vec::new();
    for (entry, note) in read_manifest() {
        if note.is_some() {
            continue;
        }
        let Some((schema, value)) = entry
            .split_once(".field=")
            .filter(|(s, _)| s.ends_with("SortRequest"))
        else {
            continue;
        };
        let sources = sort_dispatcher_sources(&source, schema, SORT_HAND_OFFS)
            .unwrap_or_else(|e| panic!("{e}"));
        let quoted = format!("\"{value}\"");
        if sources.is_empty() || sources.iter().any(|src| !src.contains(&quoted)) {
            unhandled.push(entry);
        }
    }
    assert!(
        unhandled.is_empty(),
        "sort values with no explicit dispatcher arm (they would silently sort \
         by entity key) - implement them, or mark `unhonoured #<issue>` in \
         spec-patches/request-fields.txt: {unhandled:#?}"
    );
}

/// `OVERRIDES` method name -> (the `self.<impl>(` handler it delegates to,
/// the delegation's argument list), parsed from `scripts/gen-stub-server.py`
/// (the single source of which operations are wired to which handler).
fn override_handlers() -> BTreeMap<String, (String, Vec<String>)> {
    let src = std::fs::read_to_string(repo_root().join("scripts/gen-stub-server.py"))
        .expect("read gen-stub-server.py");
    let mut out = BTreeMap::new();
    for line in src.lines() {
        let parts: Vec<&str> = line.trim_start().split('"').collect();
        if parts.len() > 6
            && parts[0] == "("
            && parts[4].starts_with("):")
            && let Some(call) = parts[5].strip_prefix("self.")
        {
            let (name, rest) = call.split_once('(').unwrap_or((call, ""));
            let args = rest
                .rsplit_once(')')
                .map_or("", |(a, _)| a)
                .split(',')
                .map(|a| a.trim().to_string())
                .filter(|a| !a.is_empty())
                .collect();
            out.insert(parts[3].to_string(), (name.to_string(), args));
        }
    }
    out
}

/// Whether an `OVERRIDES` delegation hands the request body to its handler:
/// one argument must be exactly `body` (no `None`/`&None` substitute, which
/// would produce the same handler mapping while dropping every REST field).
fn delegation_forwards_body(args: &[String]) -> bool {
    args.iter().any(|a| a == "body")
}

#[test]
fn delegation_forwards_body_rejects_dropped_bodies() {
    let args = |s: &[&str]| s.iter().map(|a| a.to_string()).collect::<Vec<_>>();
    assert!(delegation_forwards_body(&args(&["path_params", "body"])));
    assert!(!delegation_forwards_body(&args(&["path_params", "&None"])));
    assert!(!delegation_forwards_body(&args(&["path_params", "None"])));
    assert!(!delegation_forwards_body(&args(&["path_params"])));
}

/// The source of `fn <name>(` (through its closing `}` at the definition's
/// indentation) in any `server/src/*.rs` file.
fn fn_source(name: &str) -> Option<String> {
    // Recursive: handlers moved out of `main.rs` into area modules
    // (`rest/`, `search/`, #3380) must stay visible to the guards.
    let mut files = Vec::new();
    let mut dirs = vec![repo_root().join("server/src")];
    while let Some(dir) = dirs.pop() {
        for path in std::fs::read_dir(&dir)
            .expect("read server/src")
            .filter_map(Result::ok)
            .map(|e| e.path())
        {
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|x| x == "rs") {
                files.push(path);
            }
        }
    }
    files.sort();
    let needle = format!("fn {name}(");
    for file in files {
        let text = std::fs::read_to_string(&file).expect("read source");
        let Some(at) = text.find(&needle) else {
            continue;
        };
        let end = fn_end(&text, at).unwrap_or(text.len());
        return Some(text[at..end].to_string());
    }
    None
}

/// Whether a handler body (Rust source) really reads the request's
/// `operationReference` and hands it on: comments are stripped, then a
/// `.operation_reference` field read must be followed by a later bare use of
/// the bound value *as a forwarding position*: a non-macro call argument
/// (`f(x, operation_reference)`) or a struct-literal field
/// (`Cmd { operation_reference }` / `operation_reference: operation_reference`).
/// A mention only in a comment, a binding that is never used, or a use that
/// merely logs (`tracing::info!(.., operation_reference)`), discards
/// (`drop(operation_reference)`, `let _ = operation_reference`) or otherwise
/// consumes it without passing it on does not count.
fn forwards_operation_reference(src: &str) -> bool {
    let code = strip_rust_comments(src);
    const FIELD: &str = "operation_reference";
    let Some(read) = code.find(&format!(".{FIELD}")) else {
        return false;
    };
    let after = read + 1 + FIELD.len();
    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    code[after..].match_indices(FIELD).any(|(i, _)| {
        let at = after + i;
        let before = code[..at].trim_end();
        let tail = code[at + FIELD.len()..].trim_start();
        let prev = before.chars().next_back();
        let next = tail.chars().next();
        let bare = code[..at]
            .chars()
            .next_back()
            .is_some_and(|c| !is_ident(c) && c != '.')
            && !code[at + FIELD.len()..]
                .chars()
                .next()
                .is_some_and(is_ident);
        // Positioned as a list element / field value, ending the element.
        let positioned = matches!(prev, Some('(' | ',' | '{' | ':'))
            && !before.ends_with("::")
            && matches!(next, Some(')' | ',' | '}'));
        bare && positioned && enclosing_is_forwarding(&code[..at])
    })
}

/// `src` with every Rust comment and every literal's contents blanked out:
/// `//` line comments, (nested) `/* */` block comments, and the interiors of
/// string, raw-string and char literals (delimiters kept). Literals are lexed
/// so a `//` or `/*` inside one does not start a comment, and their contents
/// are masked so text in a string (e.g. a log message spelling out
/// `cancel_core(k, operation_reference)`) can never pass for code. Removed
/// text is replaced by spaces (newlines kept) so code on either side never
/// fuses.
fn strip_rust_comments(src: &str) -> String {
    let blank = |ch: char| if ch == '\n' { '\n' } else { ' ' };
    let b: Vec<char> = src.chars().collect();
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        let n = b.get(i + 1).copied();
        if c == '/' && n == Some('/') {
            while i < b.len() && b[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && n == Some('*') {
            let mut depth = 0usize;
            while i < b.len() {
                if b[i] == '/' && b.get(i + 1) == Some(&'*') {
                    depth += 1;
                    out.push_str("  ");
                    i += 2;
                } else if b[i] == '*' && b.get(i + 1) == Some(&'/') {
                    depth -= 1;
                    out.push_str("  ");
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    out.push(if b[i] == '\n' { '\n' } else { ' ' });
                    i += 1;
                }
            }
        } else if c == 'r'
            && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == '_'))
            && raw_string_hashes(&b[i + 1..]).is_some()
        {
            // Raw string `r#"..."#`: no escapes; ends at `"` + same hashes.
            let hashes = raw_string_hashes(&b[i + 1..]).unwrap_or(0);
            let open = 2 + hashes;
            out.extend(&b[i..i + open]);
            i += open;
            while i < b.len() {
                if b[i] == '"' && (1..=hashes).all(|k| b.get(i + k) == Some(&'#')) {
                    out.extend(&b[i..i + 1 + hashes]);
                    i += 1 + hashes;
                    break;
                }
                out.push(blank(b[i]));
                i += 1;
            }
        } else if c == '\'' {
            // Char literal ('x', '\'', '\u{..}') vs. lifetime ('a): a
            // literal closes with `'` within a short escape-aware span.
            let end = if n == Some('\\') {
                (i + 3..b.len().min(i + 12)).find(|&j| b[j] == '\'')
            } else if b.get(i + 2) == Some(&'\'') {
                Some(i + 2)
            } else {
                None
            };
            match end {
                Some(e) => {
                    out.push('\'');
                    out.extend(b[i + 1..e].iter().map(|&ch| blank(ch)));
                    out.push('\'');
                    i = e + 1;
                }
                None => {
                    out.push(c);
                    i += 1;
                }
            }
        } else if c == '"' {
            out.push(c);
            i += 1;
            while i < b.len() {
                if b[i] == '\\' {
                    out.push(' ');
                    if let Some(&e) = b.get(i + 1) {
                        out.push(blank(e));
                    }
                    i += 2;
                    continue;
                }
                if b[i] == '"' {
                    out.push('"');
                    i += 1;
                    break;
                }
                out.push(blank(b[i]));
                i += 1;
            }
        } else {
            out.push(c);
            i += 1;
        }
    }
    out
}

/// If `rest` (the text after an `r`) opens a raw string (`#`* then `"`),
/// the number of `#`s.
fn raw_string_hashes(rest: &[char]) -> Option<usize> {
    let h = rest.iter().take_while(|c| **c == '#').count();
    (rest.get(h) == Some(&'"')).then_some(h)
}

#[test]
fn strip_rust_comments_handles_char_literals_and_raw_strings() {
    // A `'"'` char literal must not open a phantom string that hides a
    // later comment (fail open): the commented-out forward is stripped.
    let s = strip_rust_comments("let q = '\"'; // forward(x)\nb");
    assert!(!s.contains("forward"), "{s}");
    let s = strip_rust_comments("let q = '\\''; // forward(x)\nb");
    assert!(!s.contains("forward"), "{s}");
    let s = strip_rust_comments("let q = r#\"a\"b\"#; /* forward(x) */ c");
    assert!(!s.contains("forward"), "{s}");
    assert!(s.contains("r#\"   \"#"), "{s}");
    // Literal contents are masked, delimiters kept.
    assert_eq!(strip_rust_comments("r\"//keep\" x"), "r\"      \" x");
    let s = strip_rust_comments("fn f<'a>(x: &'a str) {} // forward(x)");
    assert!(!s.contains("forward"), "{s}");
}

#[test]
fn strip_rust_comments_removes_line_and_nested_block_comments() {
    assert_eq!(strip_rust_comments("a // x\nb"), "a \nb");
    let s = strip_rust_comments("a /* x /* y */ z */ b");
    assert_eq!(s.split_whitespace().collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(strip_rust_comments("\"//no\" c"), "\"    \" c");
    assert_eq!(strip_rust_comments("\"/*no*/\\\"\" c"), "\"        \" c");
}

/// Whether the innermost open `(`/`{` before the end of `head` is a
/// forwarding context: a non-macro call (not `drop(`, not `name!(`), or a
/// struct literal (`Name {`) rather than a block or a macro body.
fn enclosing_is_forwarding(head: &str) -> bool {
    let mut depth = 0i32;
    for (i, c) in head.char_indices().rev() {
        match c {
            ')' | '}' | ']' => depth += 1,
            '(' | '{' | '[' if depth > 0 => depth -= 1,
            '(' | '{' => {
                let pre = head[..i].trim_end();
                if pre.ends_with('!') {
                    return false;
                }
                let ident: String = pre
                    .chars()
                    .rev()
                    .take_while(|c| c.is_ascii_alphanumeric() || c == &'_')
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect();
                if c == '(' {
                    return !ident.is_empty() && ident != "drop";
                }
                // `{`: a struct literal names a type (UpperCamel) directly.
                return ident.chars().next().is_some_and(|c| c.is_ascii_uppercase());
            }
            '[' => return false,
            _ => {}
        }
    }
    false
}

/// The `self.<callee>(body, …)` calls in `src` that hand the WHOLE request
/// body on as the first argument (comments and literals stripped). A handler
/// that is a thin wrapper (e.g. `create_process_instance_impl` →
/// `create_process_instance_impl_placed`, #2619) forwards the
/// `operationReference` iff its callee does.
fn body_delegations(src: &str) -> Vec<String> {
    let code = strip_rust_comments(src);
    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut out = Vec::new();
    for (at, _) in code.match_indices("self.") {
        let rest = &code[at + "self.".len()..];
        let name: String = rest.chars().take_while(|c| is_ident(*c)).collect();
        if name.is_empty() {
            continue;
        }
        let after = rest[name.len()..].trim_start();
        let Some(args) = after.strip_prefix('(') else {
            continue;
        };
        let args = args.trim_start();
        let Some(tail) = args.strip_prefix("body") else {
            continue;
        };
        if matches!(tail.trim_start().chars().next(), Some(',' | ')')) {
            out.push(name);
        }
    }
    out
}

/// Whether `handler` forwards the request's `operationReference`, either
/// directly ([`forwards_operation_reference`]) or by handing the whole body
/// to a callee that does (followed up to `depth` hops).
fn handler_forwards_operation_reference(handler: &str, depth: usize) -> bool {
    let Some(src) = fn_source(handler) else {
        return false;
    };
    if forwards_operation_reference(&src) {
        return true;
    }
    depth > 0
        && body_delegations(&src).iter().any(|callee| {
            callee != handler && handler_forwards_operation_reference(callee, depth - 1)
        })
}

#[test]
fn body_delegations_finds_only_whole_body_hand_offs() {
    let wrapper = "fn h(&self, body: &B) {\n    self.h_placed(body, P::Cluster, \"rest\").await\n}";
    assert_eq!(body_delegations(wrapper), vec!["h_placed".to_string()]);
    let field_only = "fn h(&self, body: &B) {\n    self.h_placed(body.x, P::Cluster)\n}";
    assert!(body_delegations(field_only).is_empty());
    let commented = "fn h(&self, body: &B) {\n    // self.h_placed(body)\n    self.other(k)\n}";
    assert!(body_delegations(commented).is_empty());
}

#[test]
fn forwards_operation_reference_rejects_dropping_handlers() {
    let good = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    self.cancel_core(k, operation_reference)\n}";
    assert!(forwards_operation_reference(good));
    let good_struct = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    send(Req { key, operation_reference })\n}";
    assert!(forwards_operation_reference(good_struct));
    let good_await = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    self.cancel_core(\n        k,\n        operation_reference,\n    )\n    .await\n}";
    assert!(forwards_operation_reference(good_await));
    let comment_only = "fn h(body: &Option<B>) {\n    // reads body.operation_reference (not really)\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(comment_only));
    let bound_dropped = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(bound_dropped));
    let never_read =
        "fn h(body: &Option<B>) {\n    let x = body.is_some();\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(never_read));
    let logged_only = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    tracing::info!(?k, operation_reference);\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(logged_only));
    let println_only = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    println!(\"{:?}\", operation_reference);\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(println_only));
    let dropped = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    drop(operation_reference);\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(dropped));
    let discarded = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    let _ = operation_reference;\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(discarded));
    let in_block = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    if x { operation_reference }\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(in_block));
    let block_comment = "fn h(body: &Option<B>) {\n    /* let operation_reference = body.as_ref().and_then(|b| b.operation_reference); self.cancel_core(k, operation_reference); */\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(block_comment));
    let nested_comment = "fn h(body: &Option<B>) {\n    /* outer /* inner */ let operation_reference = body.as_ref().and_then(|b| b.operation_reference); self.cancel_core(k, operation_reference); */\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(nested_comment));
    // Text inside string literals must never pass for code (#1606 review).
    let in_string = "fn h(body: &Option<B>) {\n    tracing::info!(\"body.operation_reference -> cancel_core(k, operation_reference)\");\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(in_string));
    let in_raw_string = "fn h(body: &Option<B>) {\n    let m = r#\"body.operation_reference; f(k, operation_reference)\"#;\n    self.cancel_core(k, None)\n}";
    assert!(!forwards_operation_reference(in_raw_string));
    let read_live_use_commented = "fn h(body: &Option<B>) {\n    let operation_reference = body.as_ref().and_then(|b| b.operation_reference);\n    self.cancel_core(k, /* operation_reference */ None)\n}";
    assert!(!forwards_operation_reference(read_live_use_commented));
}

/// Defect-class guard (#1606): an `operationReference` request field the
/// manifest marks as honoured (no `unhonoured #N` note) must actually be read
/// by the served operation's handler and handed on toward the `_ref` engine
/// funnel. Before #1606, `CancelProcessInstanceRequest.operationReference` and
/// its suspend/resume/set-variables siblings were listed as honoured while the
/// `OVERRIDES` delegation passed only `path_params`, silently dropping the
/// value. The guard derives, from the spec, every served operation whose body
/// reaches an honoured `*.operationReference`, and requires that operation's
/// handler (resolved through `OVERRIDES`) to read `.operation_reference` and
/// pass the bound value onward (see `forwards_operation_reference`).
#[test]
fn honoured_operation_references_are_forwarded_by_their_handler() {
    let manifest = read_manifest();
    let honoured: BTreeSet<&String> = manifest
        .iter()
        .filter(|(f, note)| note.is_none() && f.ends_with(".operationReference"))
        .map(|(f, _)| f)
        .collect();
    assert!(
        !honoured.is_empty(),
        "no honoured operationReference fields parsed - guard is blind"
    );
    let (_, by_op) = served_request_fields_by_operation();
    let handlers = override_handlers();
    let mut dropped = Vec::new();
    let mut checked = 0;
    for (op, fields) in &by_op {
        let reaches: Vec<_> = fields.iter().filter(|f| honoured.contains(f)).collect();
        if reaches.is_empty() {
            continue;
        }
        checked += 1;
        let Some((handler, args)) = handlers.get(op) else {
            dropped.push(format!("{op}: no OVERRIDES handler ({reaches:?})"));
            continue;
        };
        if !delegation_forwards_body(args) {
            dropped.push(format!(
                "{op} -> {handler}({}): OVERRIDES delegation drops the request body",
                args.join(", ")
            ));
            continue;
        }
        let forwards = handler_forwards_operation_reference(handler, 3);
        if !forwards {
            dropped.push(format!("{op} -> {handler}: drops {reaches:?}"));
        }
    }
    assert!(
        checked > 0,
        "no served operation reaches an honoured operationReference"
    );
    assert!(
        dropped.is_empty(),
        "honoured operationReference fields the handler never reads - thread the \
         reference through to the `_ref` funnel, or mark the field \
         `unhonoured #<issue>` in spec-patches/request-fields.txt: {dropped:#?}"
    );
}

/// Response-side `operationReference` fields Nano projects into its read model
/// (#1601, step 5 of #1556). Each entry is a `Schema.property` path as derived by
/// [`walk`] from a 2xx response body of a spec operation.
///
/// Camunda's read model may surface the write-side `operationReference` on read
/// results (audit log entries, batch operation items). As of the synced spec no
/// response schema carries it - neither `AuditLogResult` nor the batch operation
/// item result - so there is nothing to project and this list is empty. The
/// guard below derives the set from the spec on every run: when a re-sync adds
/// `operationReference` to any response, it fails until the field is projected
/// (and listed here, with its read-model column wired) - instead of the spec
/// silently advertising a read field Nano always omits.
const PROJECTED_RESPONSE_OPERATION_REFERENCES: &[&str] = &[];

/// Every `Schema.property` reachable from a 2xx response body of **any** spec
/// operation (served or not: an unserved read surface that gains the field is
/// still a read-side exposure Nano must decide on before serving it).
fn response_fields() -> BTreeSet<String> {
    let mut spec = Spec {
        dir: build_spec_dir(),
        files: BTreeMap::new(),
    };
    let paths = spec
        .file("rest-api.yaml")
        .get("paths")
        .and_then(Value::as_mapping)
        .expect("rest-api.yaml has paths")
        .clone();
    let mut fields = BTreeSet::new();
    let mut visited = BTreeSet::new();
    for (_, item) in paths {
        let (item, file) = match item.get("$ref").and_then(Value::as_str) {
            Some(r) => {
                let (v, f, _) = spec.resolve(r, "rest-api.yaml");
                (v, f)
            }
            None => (item.clone(), "rest-api.yaml".to_string()),
        };
        let Some(ops) = item.as_mapping() else {
            continue;
        };
        for (_, op) in ops.clone() {
            let Some(op_id) = op.get("operationId").and_then(Value::as_str) else {
                continue;
            };
            let Some(responses) = op.get("responses").and_then(Value::as_mapping) else {
                continue;
            };
            for (status, resp) in responses.clone() {
                let status = match &status {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    _ => continue,
                };
                if !status.starts_with('2') {
                    continue;
                }
                let (resp, resp_file) = match resp.get("$ref").and_then(Value::as_str) {
                    Some(r) => {
                        let (v, f, _) = spec.resolve(r, &file);
                        (v, f)
                    }
                    None => (resp, file.clone()),
                };
                let Some(content) = resp.get("content").and_then(Value::as_mapping) else {
                    continue;
                };
                for (_, media) in content.clone() {
                    if let Some(schema) = media.get("schema") {
                        let name = format!("{op_id}Response");
                        walk(
                            &mut spec,
                            schema,
                            &resp_file,
                            &name,
                            &mut fields,
                            &mut visited,
                        );
                    }
                }
            }
        }
    }
    assert!(
        fields.len() > 100,
        "derived too few response fields ({}) - is the walk broken?",
        fields.len()
    );
    fields
}

#[test]
fn response_operation_references_are_all_projected() {
    let exposed: BTreeSet<String> = response_fields()
        .into_iter()
        .filter(|f| f.ends_with(".operationReference"))
        .collect();
    let projected: BTreeSet<String> = PROJECTED_RESPONSE_OPERATION_REFERENCES
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(
        exposed, projected,
        "the spec's read-side `operationReference` fields (left) differ from the \
         ones Nano projects (right, PROJECTED_RESPONSE_OPERATION_REFERENCES in \
         server/src/request_field_guard.rs). Project a newly exposed field into \
         the read model (#1601) before listing it; drop entries upstream removed."
    );
}

#[test]
fn response_field_walk_detects_a_known_read_field() {
    // Liveness of the derivation above: a walk that silently found nothing
    // would make the projection guard vacuous.
    let fields = response_fields();
    assert!(
        fields.iter().any(|f| f.ends_with(".batchOperationKey")),
        "expected batch operation read results to be walked"
    );
}

/// Served batch-operation endpoints whose handler deliberately does NOT execute
/// through the shared batch seam, each with its `not-executing #<issue>` marker.
/// Empty: every served batch endpoint executes (#1863). Adding an entry here is
/// an explicit, tracked decision, never a silent no-op.
const NOT_EXECUTING_BATCH_ENDPOINTS: &[(&str, &str)] = &[];

/// Every spec operation (served or not) whose 2xx response is (or embeds) a
/// `BatchOperationCreatedResult` - i.e. the operation mints a batch.
fn batch_operation_endpoints() -> BTreeSet<String> {
    let mut spec = Spec {
        dir: build_spec_dir(),
        files: BTreeMap::new(),
    };
    let paths = spec
        .file("rest-api.yaml")
        .get("paths")
        .and_then(Value::as_mapping)
        .expect("rest-api.yaml has paths")
        .clone();
    let mut out = BTreeSet::new();
    for (_, item) in paths {
        let (item, file) = match item.get("$ref").and_then(Value::as_str) {
            Some(r) => {
                let (v, f, _) = spec.resolve(r, "rest-api.yaml");
                (v, f)
            }
            None => (item.clone(), "rest-api.yaml".to_string()),
        };
        let Some(ops) = item.as_mapping() else {
            continue;
        };
        for (_, op) in ops.clone() {
            let Some(op_id) = op.get("operationId").and_then(Value::as_str) else {
                continue;
            };
            let Some(responses) = op.get("responses").and_then(Value::as_mapping) else {
                continue;
            };
            // Walk every 2xx response schema RECURSIVELY (the same `walk` the
            // response-field guard uses), so a `BatchOperationCreatedResult`
            // embedded behind `$ref`s (e.g. `DeleteResourceResponse.batchOperation`)
            // is found, not just one named in the immediate response text.
            let mut fields = BTreeSet::new();
            let mut visited = BTreeSet::new();
            for (status, resp) in responses.clone() {
                let status = match &status {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    _ => continue,
                };
                if !status.starts_with('2') {
                    continue;
                }
                let (resp, resp_file) = match resp.get("$ref").and_then(Value::as_str) {
                    Some(r) => {
                        let (v, f, _) = spec.resolve(r, &file);
                        (v, f)
                    }
                    None => (resp, file.clone()),
                };
                let Some(content) = resp.get("content").and_then(Value::as_mapping) else {
                    continue;
                };
                for (_, media) in content.clone() {
                    if let Some(schema) = media.get("schema") {
                        let name = format!("{op_id}Response");
                        walk(
                            &mut spec,
                            schema,
                            &resp_file,
                            &name,
                            &mut fields,
                            &mut visited,
                        );
                    }
                }
            }
            let mints = fields
                .iter()
                .any(|f| f.starts_with("BatchOperationCreatedResult."));
            if mints {
                out.insert(snake(op_id));
            }
        }
    }
    out
}

/// #1863: a batch endpoint that mints a batch record and applies nothing
/// reports success while leaving every item untouched (the cancel /
/// resolve-incident / job-update batches did exactly that). Every SERVED spec
/// batch endpoint's handler must drive its items through the single shared
/// executor `drive_process_instance_batch`, or be listed in
/// [`NOT_EXECUTING_BATCH_ENDPOINTS`] with a `not-executing #<issue>` marker.
/// (Unserved endpoints answer 501 from the generated stub - not a silent no-op.)
#[test]
fn batch_endpoints_execute_through_the_shared_seam() {
    let endpoints = batch_operation_endpoints();
    let served = served_operations();
    let handlers = override_handlers();
    let exempt: BTreeMap<&str, &str> = NOT_EXECUTING_BATCH_ENDPOINTS.iter().copied().collect();
    for (op, marker) in &exempt {
        assert!(
            marker.starts_with("not-executing #"),
            "{op}: exemption marker must read `not-executing #<issue>`, got {marker:?}"
        );
        assert!(
            endpoints.contains(*op),
            "{op}: stale exemption, not a spec batch endpoint"
        );
    }
    let mut checked = 0;
    let mut silent = Vec::new();
    for op in endpoints.iter().filter(|op| served.contains(*op)) {
        if exempt.contains_key(op.as_str()) {
            continue;
        }
        checked += 1;
        let Some((handler, _)) = handlers.get(op) else {
            silent.push(format!("{op}: served but no OVERRIDES handler"));
            continue;
        };
        let executes = fn_source(handler).is_some_and(|src| {
            strip_rust_comments(&src).contains(".drive_process_instance_batch(")
        });
        if !executes {
            silent.push(format!("{op} -> {handler}"));
        }
    }
    assert!(
        checked >= 5,
        "found only {checked} served batch endpoints - is the derivation blind? {endpoints:?}"
    );
    assert!(
        silent.is_empty(),
        "batch endpoints whose handler never executes through \
         `drive_process_instance_batch` (a minted batch that applies nothing is \
         a silent no-op) - execute it, or list it in NOT_EXECUTING_BATCH_ENDPOINTS \
         with `not-executing #<issue>`: {silent:#?}"
    );
}

#[test]
fn batch_endpoint_derivation_finds_the_known_batches() {
    let endpoints = batch_operation_endpoints();
    for op in [
        "cancel_process_instances_batch_operation",
        "resolve_incidents_batch_operation",
        "update_jobs_batch_operation",
        "migrate_process_instances_batch_operation",
        "modify_process_instances_batch_operation",
        // Embedded behind `$ref`s: `DeleteResourceResponse.batchOperation`.
        "delete_resource",
    ] {
        assert!(endpoints.contains(op), "{op} not derived: {endpoints:?}");
    }
}

/// Defect-class guard (#4718): `query::paginate` issues key-only cursors,
/// which resume at the boundary row's *current* sort position, so a search
/// sorting on a mutable field skips or repeats rows when that field changes
/// between two pages. Every fn calling it is listed here with why its sort
/// fields never change; any other search calls `query::paginate_pinned`.
#[test]
fn plain_paginate_is_only_for_immutable_sorts() {
    const IMMUTABLE: &[(&str, &str)] = &[
        (
            "agent.rs::search_agent_instance_history",
            "append-only history items",
        ),
        ("audit_log.rs::run", "append-only audit entries"),
        (
            "decisions.rs::search_decision_definitions_impl",
            "deployed definitions",
        ),
        (
            "decisions.rs::search_decision_instances_impl",
            "completed evaluations",
        ),
        (
            "decisions.rs::search_decision_requirements_impl",
            "deployed definitions",
        ),
        (
            "process.rs::search_process_definitions_windowed",
            "deployed definitions",
        ),
        (
            "remaining.rs::search_resources_in_memory",
            "deployed resources",
        ),
    ];
    fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read source dir") {
            let path = entry.expect("source entry").path();
            if path.is_dir() {
                rust_files(&path, out);
            } else if path.extension().is_some_and(|x| x == "rs") {
                out.push(path);
            }
        }
    }
    let mut files = Vec::new();
    for dir in ["server/crates/nano-search/src", "server/src"] {
        rust_files(&repo_root().join(dir), &mut files);
    }
    let mut callers = BTreeSet::new();
    for path in files {
        // The paginator itself, and this guard's own text.
        if path.ends_with("nano-search/src/query.rs") || path.ends_with("request_field_guard.rs") {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read source");
        let file = path.file_name().unwrap_or_default().to_string_lossy();
        callers.extend(
            plain_paginate_callers(&source)
                .into_iter()
                .map(|f| format!("{file}::{f}")),
        );
    }
    let listed: BTreeSet<String> = IMMUTABLE.iter().map(|(f, _)| (*f).to_string()).collect();
    assert_eq!(
        callers, listed,
        "fns calling plain `query::paginate` (left) vs. those listed as sorting only on \
         immutable fields (right). A search with a mutable sort field must call \
         `query::paginate_pinned` (#4718)."
    );
}

/// The names of the fns in `source` calling plain `paginate`, however it is
/// imported.
fn plain_paginate_callers(source: &str) -> BTreeSet<String> {
    let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut current = String::new();
    let mut callers = BTreeSet::new();
    for line in source.lines() {
        let code = line.split("//").next().unwrap_or_default();
        if let Some((head, tail)) = code.split_once("fn ")
            && !head.ends_with(is_ident)
        {
            let name: String = tail.chars().take_while(|c| is_ident(*c)).collect();
            if !name.is_empty() {
                current = name;
            }
        }
        let calls = code.match_indices("paginate").any(|(i, m)| {
            let next = code[i + m.len()..].chars().next();
            !code[..i].ends_with(is_ident) && next.is_none_or(|c| !is_ident(c))
        });
        // `paginate as p` / `use …::paginate` would hide later calls, so a
        // bare mention counts as well as a call.
        if calls {
            callers.insert(current.clone());
        }
    }
    callers
}

#[test]
fn plain_paginate_callers_are_found_by_fn() {
    let source = "fn a() {\n    query::paginate(rows, page)\n}\n\
                  fn b() {\n    // query::paginate(\n    query::paginate_pinned(rows)\n}\n\
                  fn c<T>() {\n    let p = paginate(rows);\n}\n";
    let found: Vec<String> = plain_paginate_callers(source).into_iter().collect();
    assert_eq!(found, ["a", "c"]);
}
