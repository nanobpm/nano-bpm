/// `AREA_SOURCES` lists exactly the area modules on disk, so an area moved
/// out of `main.rs` cannot slip past the source-scanning guards.
#[test]
fn area_sources_cover_every_module_file() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/rest");
    let mut on_disk: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| {
            n.ends_with(".rs") && n != "mod.rs" && n != "tests.rs" && !n.ends_with("_tests.rs")
        })
        .collect();
    on_disk.sort();
    let listed: Vec<String> = super::AREA_SOURCES
        .iter()
        .map(|(n, _)| (*n).to_owned())
        .collect();
    assert_eq!(listed, on_disk);
}
