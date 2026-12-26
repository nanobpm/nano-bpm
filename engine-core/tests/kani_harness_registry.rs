//! Guard: every `#[kani::proof]` harness in `src/` must be registered in
//! `formal/kani/check.sh`'s `ALL_HARNESSES`, or CI never runs it. Scans
//! `engine-core/src` and every `server/crates/*/src` (epic #2533 added the
//! first harness outside engine-core).

use std::{fs, path::Path};

fn collect(dir: &Path, out: &mut Vec<String>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|e| panic!("{dir:?}: {e}")) {
        let path = entry.unwrap_or_else(|e| panic!("{e}")).path();
        if path.is_dir() {
            collect(&path, out);
        } else if path.extension().is_some_and(|x| x == "rs") {
            let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"));
            let mut pending = false;
            for line in text.lines() {
                let t = line.trim();
                if t.starts_with("#[kani::proof") {
                    pending = true;
                } else if pending {
                    if let Some(rest) = t.split("fn ").nth(1).filter(|_| !t.starts_with("#[")) {
                        let name: String = rest
                            .chars()
                            .take_while(|c| c.is_alphanumeric() || *c == '_')
                            .collect();
                        out.push(name);
                        pending = false;
                    }
                }
            }
        }
    }
}

#[test]
fn every_kani_harness_is_registered_in_check_sh() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut harnesses = Vec::new();
    collect(&root.join("src"), &mut harnesses);
    let crates = root.join("../server/crates");
    for entry in fs::read_dir(&crates).unwrap_or_else(|e| panic!("{crates:?}: {e}")) {
        let src = entry.unwrap_or_else(|e| panic!("{e}")).path().join("src");
        if src.is_dir() {
            collect(&src, &mut harnesses);
        }
    }
    assert!(
        !harnesses.is_empty(),
        "found no kani harnesses; scanner broken"
    );
    let script = fs::read_to_string(root.join("../formal/kani/check.sh"))
        .unwrap_or_else(|e| panic!("check.sh: {e}"));
    let start = script
        .find("ALL_HARNESSES=(")
        .unwrap_or_else(|| panic!("no ALL_HARNESSES"));
    let list = &script[start..];
    let list = &list[..list
        .find(')')
        .unwrap_or_else(|| panic!("unterminated list"))];
    let registered: Vec<&str> = list.lines().skip(1).map(str::trim).collect();
    let missing: Vec<&String> = harnesses
        .iter()
        .filter(|h| !registered.contains(&h.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "unregistered kani harnesses: {missing:?}"
    );
}
