//! Guard (issue #2422): the nextest profile CI runs must terminate a hung
//! test. Without `terminate-after`, one test that never finishes runs until the
//! hosted runner is lost, with no log naming the culprit.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

#[test]
fn default_nextest_profile_terminates_hung_tests() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(".config/nextest.toml");
    let text = std::fs::read_to_string(&path).unwrap();
    let line = text
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("slow-timeout"))
        .expect("server/.config/nextest.toml must set slow-timeout (#2422)");
    let section_ok = text
        .split("[profile.default]")
        .nth(1)
        .is_some_and(|rest| rest.split("\n[").next().unwrap_or("").contains(line));
    assert!(
        section_ok,
        "slow-timeout must live in [profile.default]: {line}"
    );
    assert!(
        line.contains("terminate-after"),
        "slow-timeout must terminate hung tests (terminate-after), got: {line}"
    );
}
