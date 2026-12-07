//! Provider drift guard (issue #2451): no first-party crate may enable the
//! rustls `ring` provider again, directly or through a TLS crate feature that
//! pulls it in. Every TLS connection must use `nano_tls::provider()`
//! (aws-lc-rs, hybrid ML-KEM).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::{Path, PathBuf};

/// Dependencies whose features select a rustls crypto provider.
const TLS_CRATES: &[&str] = &[
    "rustls",
    "tokio-rustls",
    "hyper-rustls",
    "reqwest",
    "tokio-tungstenite",
    "tungstenite",
];

/// Features of [`TLS_CRATES`] that enable `ring`.
const RING_FEATURES: &[&str] = &[
    "ring",
    "rustls-tls",
    "rustls-tls-webpki-roots",
    "rustls-tls-native-roots",
    "rustls-tls-manual-roots",
    "__rustls-ring",
    // reqwest 0.12: `http3` enables `rustls-tls-manual-roots` -> `__rustls-ring`.
    "http3",
];

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .unwrap()
        .to_path_buf()
}

fn manifests(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name.starts_with('.') || matches!(name.as_ref(), "target" | "node_modules") {
                continue;
            }
            manifests(&path, out);
        } else if name == "Cargo.toml" {
            out.push(path);
        }
    }
}

/// Dependency tables of one manifest: `[dependencies]`, `[dev-dependencies]`,
/// `[build-dependencies]`, `[workspace.dependencies]` and every
/// `[target.<cfg>.*dependencies]`.
fn dependency_tables(doc: &toml_edit::DocumentMut) -> Vec<&dyn toml_edit::TableLike> {
    const KINDS: &[&str] = &["dependencies", "dev-dependencies", "build-dependencies"];
    fn push<'a>(t: &'a dyn toml_edit::TableLike, tables: &mut Vec<&'a dyn toml_edit::TableLike>) {
        for kind in KINDS {
            if let Some(deps) = t.get(kind).and_then(|i| i.as_table_like()) {
                tables.push(deps);
            }
        }
    }
    let root = doc.as_table();
    let mut tables = Vec::new();
    push(root, &mut tables);
    if let Some(ws) = root.get("workspace").and_then(|i| i.as_table_like()) {
        push(ws, &mut tables);
    }
    if let Some(targets) = root.get("target").and_then(|i| i.as_table_like()) {
        for (_, target) in targets.iter() {
            if let Some(t) = target.as_table_like() {
                push(t, &mut tables);
            }
        }
    }
    tables
}

/// `[workspace.dependencies]` key -> real package name, for resolving a
/// member's `x = { workspace = true }` that inherits an alias.
fn workspace_aliases(manifest: &str) -> Vec<(String, String)> {
    let Ok(doc) = manifest.parse::<toml_edit::DocumentMut>() else {
        return Vec::new();
    };
    let Some(deps) = doc
        .as_table()
        .get("workspace")
        .and_then(|w| w.as_table_like())
        .and_then(|w| w.get("dependencies"))
        .and_then(|d| d.as_table_like())
    else {
        return Vec::new();
    };
    deps.iter()
        .filter_map(|(key, dep)| {
            let name = dep.as_table_like()?.get("package")?.as_str()?;
            Some((key.to_string(), name.to_string()))
        })
        .collect()
}

/// [`violations_inheriting`] for a manifest that inherits no workspace aliases.
fn violations(manifest: &str) -> Vec<String> {
    violations_inheriting(manifest, &[])
}

/// The ring-enabling features on one manifest's TLS dependencies. The
/// manifest is parsed as TOML, so inline, multi-line and `[dependencies.x]`
/// table forms (and `package = "..."` renames) are all covered. An
/// unparseable manifest is itself a violation (fail closed).
/// `inherited` maps the enclosing workspace's dependency aliases (see
/// [`workspace_aliases`]) so `tls = { workspace = true, features = ["ring"] }`
/// resolves to the aliased package.
fn violations_inheriting(manifest: &str, inherited: &[(String, String)]) -> Vec<String> {
    let doc = match manifest.parse::<toml_edit::DocumentMut>() {
        Ok(doc) => doc,
        Err(e) => return vec![format!("unparseable manifest: {e}")],
    };
    let mut found = Vec::new();
    // Dependency key (possibly an alias) -> real package name, for resolving
    // `[features]` forwarding like `default = ["tls?/ring"]`.
    let mut aliases: Vec<(String, String)> = Vec::new();
    for deps in dependency_tables(&doc) {
        for (key, dep) in deps.iter() {
            let table = dep.as_table_like();
            let inherits = table
                .and_then(|d| d.get("workspace"))
                .and_then(|w| w.as_bool())
                == Some(true);
            let name = table
                .and_then(|d| d.get("package"))
                .and_then(|p| p.as_str())
                .or_else(|| {
                    inherits
                        .then(|| inherited.iter().find(|(k, _)| k == key))
                        .flatten()
                        .map(|(_, n)| n.as_str())
                })
                .unwrap_or(key);
            aliases.push((key.to_string(), name.to_string()));
            let Some(dep) = dep.as_table_like() else {
                continue;
            };
            if !TLS_CRATES.contains(&name) {
                continue;
            }
            let Some(features) = dep.get("features").and_then(|f| f.as_array()) else {
                continue;
            };
            for feature in features.iter().filter_map(|f| f.as_str()) {
                if RING_FEATURES.contains(&feature) {
                    found.push(format!("{name}: \"{feature}\""));
                }
            }
        }
    }
    // Manifest-level feature forwarding: `dep/feature` and weak `dep?/feature`.
    if let Some(features) = doc
        .as_table()
        .get("features")
        .and_then(|i| i.as_table_like())
    {
        for (_, list) in features.iter() {
            let Some(list) = list.as_array() else {
                continue;
            };
            for value in list.iter().filter_map(|v| v.as_str()) {
                let Some((dep, feature)) = value.split_once('/') else {
                    continue;
                };
                let dep = dep.strip_suffix('?').unwrap_or(dep);
                let name = aliases
                    .iter()
                    .find(|(k, _)| k == dep)
                    .map_or(dep, |(_, n)| n.as_str());
                if TLS_CRATES.contains(&name) && RING_FEATURES.contains(&feature) {
                    found.push(format!("{name}: \"{feature}\""));
                }
            }
        }
    }
    found
}

#[test]
fn the_guard_detects_ring_features() {
    assert_eq!(
        violations(
            r#"[dependencies]
rustls = { version = "0.23", features = ["ring", "std"] }"#
        ),
        vec!["rustls: \"ring\""]
    );
    assert_eq!(
        violations(
            r#"[dependencies]
reqwest = { version = "0.12", features = ["json", "rustls-tls"] }"#
        ),
        vec!["reqwest: \"rustls-tls\""]
    );
    assert!(
        violations(
            r#"[dependencies]
rustls = { version = "0.23", features = ["aws_lc_rs"] }"#
        )
        .is_empty()
    );
    assert!(
        violations(
            r#"[dependencies]
reqwest = { features = ["rustls-tls-webpki-roots-no-provider"] }"#
        )
        .is_empty()
    );
}

#[test]
fn the_guard_detects_multi_line_table_and_renamed_forms() {
    let multi_line = "[dependencies]\nrustls = { version = \"0.23\", features = [\n  \"std\",\n  \"ring\",\n] }\n";
    assert_eq!(violations(multi_line), vec!["rustls: \"ring\""]);
    let table = "[dependencies.rustls]\nversion = \"0.23\"\nfeatures = [\"ring\"]\n";
    assert_eq!(violations(table), vec!["rustls: \"ring\""]);
    let dev = "[dev-dependencies]\nreqwest = { version = \"0.12\", features = [\"rustls-tls\"] }\n";
    assert_eq!(violations(dev), vec!["reqwest: \"rustls-tls\""]);
    let target = "[target.'cfg(unix)'.dependencies]\ntokio-rustls = { version = \"0.26\", features = [\"ring\"] }\n";
    assert_eq!(violations(target), vec!["tokio-rustls: \"ring\""]);
    let workspace =
        "[workspace.dependencies]\nhyper-rustls = { version = \"0.27\", features = [\"ring\"] }\n";
    assert_eq!(violations(workspace), vec!["hyper-rustls: \"ring\""]);
    let renamed = "[dependencies]\ntls = { package = \"rustls\", version = \"0.23\", features = [\"ring\"] }\n";
    assert_eq!(violations(renamed), vec!["rustls: \"ring\""]);
    assert_eq!(violations("[dependencies\n").len(), 1);
}

#[test]
fn the_guard_detects_manifest_feature_forwarding() {
    let forward = "[dependencies]\nrustls = { version = \"0.23\", features = [\"aws_lc_rs\"] }\n[features]\ndefault = [\"rustls/ring\"]\n";
    assert_eq!(violations(forward), vec!["rustls: \"ring\""]);
    let weak = "[dependencies]\nreqwest = { version = \"0.12\", optional = true }\n[features]\nnet = [\"reqwest?/rustls-tls\"]\n";
    assert_eq!(violations(weak), vec!["reqwest: \"rustls-tls\""]);
    let alias = "[dependencies]\ntls = { package = \"rustls\", version = \"0.23\" }\n[features]\nx = [\"tls/ring\"]\n";
    assert_eq!(violations(alias), vec!["rustls: \"ring\""]);
    let ok = "[dependencies]\nrustls = \"0.23\"\n[features]\nx = [\"rustls/aws_lc_rs\", \"dep:rustls\"]\n";
    assert!(violations(ok).is_empty());
}

#[test]
fn the_guard_detects_reqwest_http3() {
    let http3 = "[dependencies]\nreqwest = { version = \"0.12\", features = [\"http3\"] }\n";
    assert_eq!(violations(http3), vec!["reqwest: \"http3\""]);
    let forward = "[dependencies]\nreqwest = \"0.12\"\n[features]\nq = [\"reqwest/http3\"]\n";
    assert_eq!(violations(forward), vec!["reqwest: \"http3\""]);
}

#[test]
fn the_guard_resolves_inherited_workspace_aliases() {
    let workspace = "[workspace.dependencies]\ntls = { package = \"rustls\", version = \"0.23\", default-features = false }\n";
    assert!(violations(workspace).is_empty());
    let inherited = workspace_aliases(workspace);
    let member = "[dependencies]\ntls = { workspace = true, features = [\"ring\"] }\n";
    assert_eq!(
        violations_inheriting(member, &inherited),
        vec!["rustls: \"ring\""]
    );
    let forward = "[dependencies]\ntls = { workspace = true }\n[features]\nx = [\"tls/ring\"]\n";
    assert_eq!(
        violations_inheriting(forward, &inherited),
        vec!["rustls: \"ring\""]
    );
    // A local `tls` that does not inherit is not the workspace alias.
    let local = "[dependencies]\ntls = { version = \"1\", features = [\"ring\"] }\n";
    assert!(violations_inheriting(local, &inherited).is_empty());
}

/// The workspace manifest governing `path`: the nearest ancestor (or itself)
/// declaring `[workspace]`.
fn enclosing_workspace(path: &Path, root: &Path) -> Option<PathBuf> {
    let mut dir = path.parent();
    while let Some(d) = dir {
        let candidate = d.join("Cargo.toml");
        if let Ok(text) = std::fs::read_to_string(&candidate)
            && let Ok(doc) = text.parse::<toml_edit::DocumentMut>()
            && doc.as_table().contains_key("workspace")
        {
            return Some(candidate);
        }
        if d == root {
            break;
        }
        dir = d.parent();
    }
    None
}

#[test]
fn no_first_party_crate_enables_the_ring_provider() {
    let root = repo_root();
    assert!(
        root.join("server/Cargo.toml").is_file(),
        "repo root {root:?}"
    );
    let mut paths = Vec::new();
    manifests(&root, &mut paths);
    assert!(paths.len() > 5, "found too few manifests: {paths:?}");
    let mut bad = Vec::new();
    for path in paths {
        let text = std::fs::read_to_string(&path).unwrap();
        let inherited = enclosing_workspace(&path, &root)
            .and_then(|ws| std::fs::read_to_string(ws).ok())
            .map(|ws| workspace_aliases(&ws))
            .unwrap_or_default();
        for v in violations_inheriting(&text, &inherited) {
            bad.push(format!("{}: {v}", path.display()));
        }
    }
    assert!(
        bad.is_empty(),
        "first-party crates enable the rustls `ring` provider; use aws-lc-rs via nano_tls (#2451):\n{}",
        bad.join("\n")
    );
}

/// Ways to build a reqwest client that bypass the canonical provider. With the
/// `*-no-provider` reqwest backend they panic ("No provider set") unless the
/// process default happens to be installed, so all must go through
/// `nano_tls::reqwest_client_builder()` / `nano_tls::reqwest_client()`.
const BYPASSES: &[&str] = &[
    "reqwest::Client::new(",
    "reqwest::Client::builder(",
    "reqwest::Client::default(",
    "reqwest::ClientBuilder::",
    "reqwest::get(",
    "reqwest::blocking::",
];

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name.starts_with('.')
                || matches!(name.as_ref(), "target" | "node_modules" | "nano-tls")
            {
                continue;
            }
            sources(&path, out);
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
}

#[test]
fn every_reqwest_client_is_built_through_nano_tls() {
    let root = repo_root();
    let mut paths = Vec::new();
    for dir in [
        "server/src",
        "server/crates",
        // Integration tests build clients too; without a provider they
        // panic at runtime exactly like production code would.
        "server/tests",
        "processos/src",
        "processos/tests",
    ] {
        sources(&root.join(dir), &mut paths);
    }
    assert!(paths.len() > 10, "found too few sources: {}", paths.len());
    let mut bad = Vec::new();
    for path in paths {
        let text = std::fs::read_to_string(&path).unwrap();
        for (i, line) in text.lines().enumerate() {
            if line.trim_start().starts_with("//") {
                continue;
            }
            for pat in BYPASSES {
                if line.contains(pat) {
                    bad.push(format!("{}:{}: {pat}", path.display(), i + 1));
                }
            }
        }
    }
    assert!(
        bad.is_empty(),
        "reqwest clients built outside nano_tls (#2451) panic without a provider; use nano_tls::reqwest_client_builder():\n{}",
        bad.join("\n")
    );
}
