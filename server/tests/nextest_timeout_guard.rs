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
            && text.contains("export NANO_TEST_AS_LIMIT_KB=3500000\n")
            && text.contains("-- cargo nextest run --archive-file"),
        "ci.yml server Test step must cap test memory with ulimit -v (#2422)"
    );
}

/// The server test step logs resources and fails with its log before the
/// hosted runner is lost (#2422): a background monitor, a step timeout below
/// ~50 min, and a pinned test-thread count.
#[test]
fn ci_workflow_server_test_step_is_observable_and_bounded() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/ci.yml");
    let text = std::fs::read_to_string(&path).unwrap();
    let step = text
        .split("      - name: Test\n        working-directory: server\n")
        .nth(1)
        .and_then(|rest| rest.split("\n  server:").next())
        .expect("server Test step present");
    assert!(
        step.contains("ci-resource-monitor.sh 30 \"$RUNNER_TEMP/resource-monitor.log\" &"),
        "monitor missing"
    );
    assert!(
        step.contains("name: server-test-resource-monitor") && step.contains("if: always()"),
        "monitor log must be uploaded as an artifact"
    );
    assert!(step.contains("--test-threads 4"), "test threads not pinned");
    let minutes: u32 = step
        .lines()
        .find_map(|l| l.trim().strip_prefix("timeout-minutes:"))
        .expect("step timeout-minutes")
        .trim()
        .parse()
        .unwrap();
    assert!(
        minutes <= 40,
        "step timeout must stay at or below 40 min (add a shard instead, #4882), got {minutes}"
    );
    let monitor =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../scripts/ci-resource-monitor.sh");
    assert!(monitor.exists(), "scripts/ci-resource-monitor.sh missing");
}

/// The server gate is split into clippy / build / test jobs (#2422) and the
/// required check `server (clippy + test)` aggregates them; it must run with
/// `always()` so a failed member fails it instead of skipping it.
#[test]
fn ci_workflow_server_gate_is_split_and_aggregated() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/ci.yml");
    let text = std::fs::read_to_string(&path).unwrap();
    for job in [
        "  server-clippy:\n",
        "  server-build:\n",
        "  server-test:\n",
        "  server-security-e2e:\n",
        "  read-model-test:\n",
        "  rust-worker-test:\n",
    ] {
        assert!(text.contains(job), "missing job {job:?}");
    }
    let agg = text
        .split("\n  server:\n    name: server (clippy + test)\n")
        .nth(1)
        .and_then(|rest| rest.split("\n\n  ").next())
        .expect("aggregate server job present");
    assert!(
        agg.contains(
            "needs: [changes, server-clippy, server-build, server-test, console-login-e2e, server-security-e2e, read-model-test, rust-worker-test]"
        )
    );
    assert!(agg.contains("if: ${{ always() && "));
    // The fail-closed check lives in scripts/ci-needs-gate.mjs: it must see
    // every member's result (the whole `needs` context) and name each member.
    assert!(agg.contains("NEEDS: ${{ toJSON(needs) }}"));
    assert!(agg.contains(
        "run: node scripts/ci-needs-gate.mjs changes server-clippy server-build server-test console-login-e2e server-security-e2e read-model-test rust-worker-test"
    ));
    // The archived tests read the gitignored build/spec/ tree at runtime, so
    // server-build must ship it and server-test must restore it (#2422).
    let test_job = text
        .split("\n  server-test:\n")
        .nth(1)
        .and_then(|rest| rest.split("\n\n  ").next())
        .expect("server-test job present");
    assert!(text.contains("name: server-tests-build-spec\n          path: build/spec\n          if-no-files-found: error"));
    assert!(test_job.contains("name: server-tests-build-spec\n          path: build/spec\n"));
}

/// Root cause of the lost `server (clippy + test)` runners (#2425): the runner
/// was starved while one host ran clippy, then compiled and linked every test
/// binary, then ran the tests. The test run itself is light (under 1.3 GB used
/// and under 400 host threads, peer TLS tests included), and since the split
/// (#2436) no runner has been lost. Two invariants keep it that way:
///
/// * server-test never compiles: it installs no Rust toolchain and runs only
///   the prebuilt archive, so a compile can never again share a host with the
///   test run;
/// * server-build, the only phase that still needs gigabytes (rustc and the
///   linker), runs under the host-resource watchdog with a step timeout below
///   the ~50 min loss point, so a starved build fails with a named log and an
///   uploaded monitor trail instead of losing the runner.
#[test]
fn ci_workflow_server_compile_never_shares_the_test_host() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/workflows/ci.yml");
    let text = std::fs::read_to_string(&path).unwrap();
    let job = |name: &str| -> String {
        text.split(&format!("\n  {name}:\n"))
            .nth(1)
            .and_then(|rest| rest.split("\n\n  ").next())
            .unwrap_or_else(|| panic!("{name} job present"))
            .to_string()
    };
    let test_job = job("server-test");
    for forbidden in [
        "rust-toolchain",
        "rust-cache",
        "sccache",
        "cargo build",
        "cargo nextest archive",
        "--no-run",
    ] {
        assert!(
            !test_job.contains(forbidden),
            "server-test must not compile ({forbidden:?} found, #2425)"
        );
    }
    assert!(test_job.contains("cargo nextest run --archive-file"));

    let build_job = job("server-build");
    let step = build_job
        .split("      - name: Build the test archive\n")
        .nth(1)
        .and_then(|rest| rest.split("\n      - ").next())
        .expect("Build the test archive step present");
    assert!(
        step.contains("ci-resource-monitor.sh 30 \"$RUNNER_TEMP/resource-monitor.log\" &"),
        "build monitor missing (#2425)"
    );
    assert!(
        step.contains("node ../scripts/ci-resource-watchdog.mjs -- cargo nextest archive"),
        "the archive build must run under the host-resource watchdog (#2425)"
    );
    let minutes: u32 = step
        .lines()
        .find_map(|l| l.trim().strip_prefix("timeout-minutes:"))
        .expect("build step timeout-minutes")
        .trim()
        .parse()
        .unwrap();
    assert!(
        minutes < 50,
        "build step timeout must stay below 50 min, got {minutes}"
    );
    assert!(
        build_job.contains("name: server-build-resource-monitor")
            && build_job.contains("if: always()"),
        "build monitor log must be uploaded as an artifact (#2425)"
    );
}
