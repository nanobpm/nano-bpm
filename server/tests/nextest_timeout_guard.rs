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

/// Guard (issue #2422): CI runs every server test process under an
/// address-space cap, so a test whose memory grows without bound fails with its
/// name instead of starving the hosted runner. CI exports
/// `NANO_TEST_AS_LIMIT_KB` next to its `ulimit -v`; when it is set, the cap must
/// actually be in force on this test process.
#[test]
fn ci_test_processes_run_under_a_memory_cap() {
    let Ok(expected_kb) = std::env::var("NANO_TEST_AS_LIMIT_KB") else {
        return;
    };
    let expected: u64 = expected_kb
        .parse()
        .expect("NANO_TEST_AS_LIMIT_KB is a number");
    let limits = std::fs::read_to_string("/proc/self/limits").unwrap();
    let line = limits
        .lines()
        .find(|l| l.starts_with("Max address space"))
        .expect("/proc/self/limits lists Max address space");
    let soft = line.split_whitespace().nth(3).unwrap();
    assert_eq!(
        soft.parse::<u64>().ok(),
        Some(expected * 1024),
        "test process must run under the CI memory cap (#2422): {line}"
    );
}

/// The CI workflow's server test step sets the cap the runtime guard checks.
#[test]
fn ci_workflow_caps_server_test_memory() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/ci.yml");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(
        text.contains("ulimit -v 3500000")
            && text.contains("NANO_TEST_AS_LIMIT_KB=3500000 cargo nextest run --workspace"),
        "ci.yml server Test step must cap test memory with ulimit -v (#2422)"
    );
}
