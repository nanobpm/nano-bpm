//! Defect-class guard (#4619 review): `Instant::now()` panics on
//! `wasm32-unknown-unknown`, where this crate also runs, and a type-check does
//! not catch it. Production code times itself with `hold::Timer`, the one
//! target-aware clock.

use std::path::Path;

/// The line numbers in `source` that read `Instant::now()` outside comments
/// and inline `#[cfg(test)]` modules. Relies on rustfmt's layout: a top-level
/// module ends at the first `}` in column 0.
fn unguarded(source: &str) -> Vec<usize> {
    let mut hits = Vec::new();
    let mut after_cfg_test = false;
    let mut in_tests = false;
    for (n, line) in source.lines().enumerate() {
        if in_tests {
            in_tests = line != "}";
            continue;
        }
        if after_cfg_test && line.contains("mod ") && line.ends_with('{') {
            in_tests = true;
        } else if line.contains("Instant::now") && !line.trim_start().starts_with("//") {
            hits.push(n + 1);
        }
        after_cfg_test = line == "#[cfg(test)]";
    }
    hits
}

fn scan(dir: &Path, files: &mut usize, hits: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).expect("read src") {
        let path = entry.expect("read src entry").path();
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        if path.is_dir() {
            scan(&path, files, hits);
        } else if name.ends_with(".rs") && !name.ends_with("tests.rs") && name != "hold.rs" {
            *files += 1;
            let source = std::fs::read_to_string(&path).expect("read source");
            hits.extend(
                unguarded(&source)
                    .iter()
                    .map(|n| format!("{}:{n}", path.display())),
            );
        }
    }
}

#[test]
fn production_code_reads_no_clock_that_panics_on_wasm() {
    let (mut files, mut hits) = (0, Vec::new());
    scan(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
        &mut hits,
    );
    assert!(files > 1, "the scan found no sources");
    assert!(
        hits.is_empty(),
        "use `crate::hold::Timer`: `Instant::now()` panics on wasm32 at {hits:?}"
    );
}

#[test]
fn the_scan_sees_production_clocks_and_skips_test_modules() {
    let source = "\
fn a() {
    // Instant::now() in a comment
    let t = Instant::now();
}
#[cfg(test)]
mod tests {
    fn b() {
        let t = Instant::now();
    }
}
fn c() {
    let t = std::time::Instant::now();
}
";
    assert_eq!(unguarded(source), [3, 12]);
}
