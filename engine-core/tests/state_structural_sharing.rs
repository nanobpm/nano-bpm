//! #3376 defect-class guard: `Engine::snapshot()` clones the whole `State`, so
//! every collection field of `State` and of the nested structs it holds must be
//! structurally shared (`SharedMap` / `SharedSet` / `SharedQueue`, O(1) clone).
//! A plain `BTreeMap` / `BTreeSet` / `VecDeque` / `HashMap` / `Vec` field makes
//! the snapshot clone O(n) in that collection again. The check reads the
//! declared field types from source, so a new deep-cloned field fails here the
//! moment it is declared. A deep collection nested inside a shared one
//! (`SharedMap<K, BTreeMap<..>>`) counts too: the first post-snapshot
//! mutation of its entry clones it whole.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

/// `(source, struct)` pairs whose fields are cloned by `Engine::snapshot()`.
const STRUCTS: &[(&str, &str)] = &[
    (include_str!("../src/state/types.rs"), "State"),
    (include_str!("../src/state/types.rs"), "RoutedDeliveries"),
    (
        include_str!("../src/state/types.rs"),
        "DeletedResourceArchive",
    ),
    (
        include_str!("../src/state/element_index.rs"),
        "ElementResourceIndex",
    ),
    (
        include_str!("../src/state/element_index.rs"),
        "ResourceIndex",
    ),
    (
        include_str!("../src/state/element_index.rs"),
        "LiveResourceIndex",
    ),
    (
        include_str!("../src/cluster_vars.rs"),
        "ClusterVariableState",
    ),
    (include_str!("../src/identity/mod.rs"), "IdentityState"),
    (
        include_str!("../src/global_listeners.rs"),
        "GlobalTaskListenerState",
    ),
    (include_str!("../src/state/types.rs"), "DeferredStartQueue"),
];

/// Fields that are deliberately not shared, each bounded by construction.
const ALLOWED: &[(&str, &str)] = &[
    // Per-job inner `Vec`: capped at `SETTLED_TOKENS_PER_JOB_CAP` lease tokens,
    // so a path copy clones a constant-size value.
    ("State", "settled_jobs"),
];

const DEEP: &[&str] = &[
    "BTreeMap<",
    "BTreeSet<",
    "VecDeque<",
    "HashMap<",
    "HashSet<",
    "Vec<",
];

/// `(field, type)` of every field declared in `struct name { … }` in `src`,
/// joining a type that wraps onto the next line.
fn fields(src: &str, name: &str) -> Vec<(String, String)> {
    let header = format!("pub struct {name} {{");
    let start = src
        .find(&header)
        .unwrap_or_else(|| panic!("struct {name} not found"));
    let body = &src[start + header.len()..];
    let end = body.find("\n}\n").unwrap();
    let mut out = Vec::new();
    let mut lines = body[..end].lines().map(str::trim).peekable();
    while let Some(line) = lines.next() {
        if line.starts_with("//") || line.starts_with('#') {
            continue;
        }
        let line = line
            .strip_prefix("pub(crate) ")
            .or_else(|| line.strip_prefix("pub "))
            .unwrap_or(line);
        let Some((field, ty)) = line.split_once(':') else {
            continue;
        };
        if field.is_empty()
            || !field
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        {
            continue;
        }
        let mut ty = ty.trim().to_owned();
        if ty.is_empty() {
            ty = lines.next().unwrap_or_default().to_owned();
        }
        out.push((field.to_owned(), ty));
    }
    out
}

fn is_deep(ty: &str) -> bool {
    // Any occurrence, not only the outermost type: a deep collection nested
    // in a shared one (`SharedMap<K, BTreeMap<..>>`) is deep-cloned whole on
    // the first post-snapshot mutation of its entry (#3730 review).
    DEEP.iter().any(|p| {
        ty.match_indices(p).any(|(i, _)| {
            !ty[..i]
                .chars()
                .next_back()
                .is_some_and(|c| c.is_alphanumeric() || c == '_')
        })
    })
}

#[test]
fn snapshot_cloned_collections_are_structurally_shared() {
    let mut deep = Vec::new();
    for (src, name) in STRUCTS {
        let fs = fields(src, name);
        assert!(!fs.is_empty(), "no fields parsed for {name}");
        for (field, ty) in fs {
            if is_deep(&ty) && !ALLOWED.contains(&(name, field.as_str())) {
                deep.push(format!("{name}::{field}: {ty}"));
            }
        }
    }
    assert!(
        deep.is_empty(),
        "deep-cloned collections in snapshot state (use SharedMap/SharedSet/SharedQueue): {deep:#?}"
    );
}

#[test]
fn guard_detects_a_deep_field() {
    let src = "pub struct S {\n    /// doc\n    pub a: crate::shared_map::SharedMap<u64, u64>,\n    pub b:\n        std::collections::BTreeMap<u64, u64>,\n    c: [BTreeSet<(u64, u64)>; 3],\n    d: SharedMap<String, BTreeMap<String, u64>>,\n    e: SharedMap<String, MyVec<u64>>,\n}\n";
    let deep: Vec<_> = fields(src, "S")
        .into_iter()
        .filter(|(_, ty)| is_deep(ty))
        .map(|(f, _)| f)
        .collect();
    assert_eq!(deep, ["b", "c", "d"]);
}
