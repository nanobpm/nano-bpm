//! Defect-class guard (#3345 review): a read helper must never silently drop
//! a row that fails to read or decode, or a collector that promises to fail
//! closed returns a partial result. Rows go through `or_corrupt`, like the
//! prepare/query step before them.

use std::path::Path;

const FORBIDDEN: [&str; 2] = ["filter_map(Result::ok)", "filter_map(|r| r.ok())"];

fn scan(dir: &Path, hits: &mut Vec<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            scan(&path, hits);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            for (n, line) in text.lines().enumerate() {
                if FORBIDDEN.iter().any(|p| line.contains(p)) {
                    hits.push(format!("{}:{}", path.display(), n + 1));
                }
            }
        }
    }
}

#[test]
fn read_helpers_never_drop_unreadable_rows() {
    let mut hits = Vec::new();
    scan(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut hits,
    );
    assert!(hits.is_empty(), "rows silently dropped at: {hits:?}");
}
