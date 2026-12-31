// Tests for the intermittent-test watcher (#2528): log/JUnit parsing, the
// classification, and the idempotent issue upsert.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmodSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import {
  repoDefaultBranch,
  e2eSubjectDirs,
  e2eSuiteCrate,
  rustPathDepDirs,
  playwrightTestDirs,
  __setTypescriptModuleForTest,
  MISSING_SCRIPTS_DEPS,
  MissingScriptsDepsError,
  parseCargoDeps,
  harnessSource,
  changeSource,
  classify,
  classifyFailures,
  collectFailures,
  canonicalTest,
  relativeTestFile,
  drainRuns,
  backfillRuns,
  backfillOutcome,
  failureExcerpt,
  nextestBlockMask,
  namesPath,
  namesDir,
  referencedPaths,
  testSourcePath,
  inferredIdentity,
  drainWorkflows,
  watchedWorkflows,
  crateDirMatches,
  issueBody,
  LABEL,
  markerFor,
  parseArgs,
  parseJunit,
  FILES_JQ,
  updateCommands,
  parseLog,
  parseBuildFailures,
  failSafe,
  runVerdicts,
  suspectClassifier,
  workflowContext,
  isNotFound,
  parseNextestLog,
  parseNodeTapLog,
  planUpsert,
  trackedFile,
  trackedName,
  gateOutcome,
  gatePrNumbers,
  parseEnforce,
  isMergifyBatch,
  planGate,
  runGate,
} from "./intermittent-tests.mjs";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const P = "Lint & Test (Node 22.x)\tUNKNOWN STEP\t2026-12-05T18:14:25.1227760Z ";

// Excerpt of https://github.com/jwulf/c8ctl-plugin-nano/actions/runs/47552417581 (--log-failed).
const TAP = [
  "# Subtest: createIdleLivenessMonitor with a coarse (ps) sampler still defers while CPU advances",
  "ok 603 - createIdleLivenessMonitor with a coarse (ps) sampler still defers while CPU advances",
  "  ---",
  "  duration_ms: 1500.673622",
  "  type: 'test'",
  "  ...",
  "# Subtest: createIdleLivenessMonitor defers while an activity hold (in-flight tool call) is set, kills once it clears",
  "not ok 604 - createIdleLivenessMonitor defers while an activity hold (in-flight tool call) is set, kills once it clears",
  "  ---",
  "  duration_ms: 61.723867",
  "  type: 'test'",
  "  location: '/home/runner/work/c8ctl-plugin-nano/c8ctl-plugin-nano/agent-workers.test.mjs:5714:1'",
  "  failureType: 'testCodeFailure'",
  "  error: |-",
  "    1 !== 0",
  "  ...",
  "# Subtest: suite",
  "    # Subtest: leaf passes",
  "    ok 1 - leaf passes",
  "      ---",
  "      ...",
  "    # Subtest: leaf \\#309 fails",
  "    not ok 2 - leaf \\#309 fails",
  "      ---",
  "      location: '/home/runner/work/c8ctl-plugin-nano/c8ctl-plugin-nano/git.test.mjs:10:3'",
  "      failureType: 'testCodeFailure'",
  "      ...",
  "not ok 605 - suite",
  "  ---",
  "  location: '/home/runner/work/c8ctl-plugin-nano/c8ctl-plugin-nano/git.test.mjs:1:1'",
  "  failureType: 'subtestsFailed'",
  "  ...",
  "# Subtest: /home/runner/work/c8ctl-plugin-nano/c8ctl-plugin-nano/agentic-ws-auth.test.mjs",
  "not ok 606 - /home/runner/work/c8ctl-plugin-nano/c8ctl-plugin-nano/agentic-ws-auth.test.mjs",
  "  ---",
  "  failureType: 'testCodeFailure'",
  "  ...",
  "# fail 3",
]
  .map((l) => P + l)
  .join("\n");

test("node:test TAP: leaf failures with file, ancestry, unescaped names; subtestsFailed parents dropped", () => {
  assert.deepEqual(parseNodeTapLog(TAP), [
    {
      name: "createIdleLivenessMonitor defers while an activity hold (in-flight tool call) is set, kills once it clears",
      framework: "node",
      file: "agent-workers.test.mjs",
    },
    { name: "suite > leaf #309 fails", framework: "node", file: "git.test.mjs" },
    { name: "agentic-ws-auth.test.mjs", framework: "node", file: "agentic-ws-auth.test.mjs" },
  ]);
});

const NEXTEST = [
  "server (test)\tTest\t2026-12-05T05:58:14.2718839Z         PASS [   0.010s] (1772/2549) nano-server-storage seglog::tests::ok",
  "server (test)\tTest\t2026-12-05T05:58:14.2718839Z         FAIL [   3.850s] (1773/2549) nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server clustered_startup_tests::idle_tick_activates_capability_latches_once_the_gate_opens",
  "     TIMEOUT [  60.001s] nanobpmn-engine-core::golden_replay replay::whole_journal",
  "server (test)\tTest\t2026-12-05T05:58:15.9600436Z         FAIL [   3.850s] (1773/2549) nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server clustered_startup_tests::idle_tick_activates_capability_latches_once_the_gate_opens",
].join("\n");

test("nextest log: FAIL/TIMEOUT lines, de-duplicated against the summary", () => {
  assert.deepEqual(
    parseNextestLog(NEXTEST).map((t) => t.name),
    [
      "nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server clustered_startup_tests::idle_tick_activates_capability_latches_once_the_gate_opens",
      "nanobpmn-engine-core::golden_replay replay::whole_journal",
    ],
  );
  assert.equal(parseLog(NEXTEST).length, 2);
});

test("JUnit: nextest and node:test reports, only failed/errored cases", () => {
  const nextest = `<?xml version="1.0"?><testsuites><testsuite name="nanobpmn-engine-core::golden_replay">
    <testcase name="replay::ok" classname="nanobpmn-engine-core::golden_replay" time="0.1"/>
    <testcase name="replay::whole_journal" classname="nanobpmn-engine-core::golden_replay" time="1"><failure type="test failure">boom &amp; more</failure></testcase>
  </testsuite></testsuites>`;
  assert.deepEqual(parseJunit(nextest), [
    {
      name: "nanobpmn-engine-core::golden_replay replay::whole_journal",
      framework: "nextest",
      binary: "nanobpmn-engine-core::golden_replay",
      test: "replay::whole_journal",
      file: null,
    },
  ]);
  const node = `<testsuites><testcase name="a &quot;x&quot; passes" file="/home/runner/work/r/r/a.test.mjs"/>
    <testcase name="createGitRunner abort race" classname="test" file="/home/runner/work/r/r/git.test.mjs" time="1"><error message="x"/></testcase></testsuites>`;
  assert.deepEqual(parseJunit(node), [{ name: "createGitRunner abort race", framework: "junit", file: "git.test.mjs" }]);
});

test("classify: a change to the test file or its subject is not intermittent", () => {
  const node = { name: "x", framework: "node", file: "agent-workers.test.mjs" };
  assert.equal(classify(node, ["agent-workers.test.mjs"]).intermittent, false);
  assert.equal(classify(node, ["agent-workers.mjs"]).intermittent, false);
  assert.equal(classify(node, ["README.md", "git.mjs"]).intermittent, true);
  assert.equal(classify(node, []).intermittent, true);

  const unit = parseNextestLog("FAIL [ 1.0s] nanobpmn-engine-core engine::join_guard::tests::ready")[0];
  assert.equal(classify(unit, ["engine-core/src/engine/join_guard.rs"]).intermittent, false);
  assert.equal(classify(unit, ["engine-core/src/engine/join_guard/mod.rs"]).intermittent, false);
  assert.equal(classify(unit, ["engine-core/src/bpmn.rs", "engine-core/src/tests.rs"]).intermittent, true, "generic `tests` stem never matches");

  const integ = parseNextestLog("FAIL [ 1.0s] nanobpmn-engine-core::golden_replay replay::whole_journal")[0];
  assert.equal(classify(integ, ["engine-core/tests/golden_replay.rs"]).intermittent, false);
  assert.equal(classify(integ, ["server/src/main.rs"]).intermittent, true);

  const bin = parseNextestLog(
    "FAIL [ 1.0s] nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server clustered_startup_tests::idle_tick",
  )[0];
  assert.equal(classify(bin, ["server/src/clustered_startup_tests.rs"]).intermittent, false);
  assert.equal(classify(bin, ["docs/x.md"]).intermittent, true);
});

const T = { name: "createGitRunner abort race", framework: "node", file: "git.test.mjs" };
const run = (n) => ({ url: `https://github.com/o/r/actions/runs/${n}`, branch: `b${n}`, sha: `${n}`.padEnd(40, "a"), event: "pull_request", date: "2026-12-05" });

test("upsert: create, then a second failure appends to the same issue, and a repeat is a no-op", () => {
  const issues = [];
  const first = planUpsert(issues, T, run(1));
  assert.equal(first.action, "create");
  assert.match(first.title, /^Intermittent test: createGitRunner abort race$/);
  assert.ok(first.body.startsWith(markerFor(T.name)));
  issues.push({ number: 7, state: "OPEN", body: first.body });
  assert.equal(trackedName(issues[0]), T.name);

  const second = planUpsert(issues, T, run(2));
  assert.equal(second.action, "update");
  assert.equal(second.number, 7);
  assert.equal(second.reopen, false);
  assert.ok(second.body.includes(run(1).url) && second.body.includes(run(2).url));
  assert.ok(second.body.indexOf(run(1).url) < second.body.indexOf(run(2).url), "runs are appended in order");
  issues[0].body = second.body;

  assert.deepEqual(planUpsert(issues, T, run(2)), { action: "noop", number: 7, reason: "run already listed" });
  // A different test never matches this issue.
  assert.equal(planUpsert(issues, { ...T, name: "createGitRunner abort" }, run(3)).action, "create");
});

test("upsert: a recurrence on a closed issue reopens it (the fix did not hold)", () => {
  const issues = [{ number: 9, state: "CLOSED", body: issueBody(T, [run(1)]) }];
  const p = planUpsert(issues, T, run(2));
  assert.equal(p.action, "update");
  assert.equal(p.reopen, true);
});

test("upsert: closed-as-fixed reopens; closed-as-not-planned/duplicate records the run but stays closed (#2537)", () => {
  const closed = (stateReason) => [{ number: 9, state: "CLOSED", stateReason, body: issueBody(T, [run(1)]) }];
  for (const reason of ["COMPLETED", "completed", null, undefined]) {
    const p = planUpsert(closed(reason), T, run(2));
    assert.equal(p.action, "update");
    assert.equal(p.reopen, true, `stateReason ${reason} reopens: the fix did not hold`);
  }
  for (const reason of ["NOT_PLANNED", "not_planned", "DUPLICATE"]) {
    const p = planUpsert(closed(reason), T, run(2));
    assert.equal(p.action, "update", "the recurrence is still recorded");
    assert.ok(p.body.includes(run(2).url));
    assert.equal(p.reopen, false, `stateReason ${reason} is a deliberate dismissal; never reopened`);
  }
});

test("upsert: the tracked-issue list fetches stateReason so the reopen policy can see it (#2537)", () => {
  const src = readFileSync(join(root, "scripts/intermittent-tests.mjs"), "utf8");
  assert.match(src, /--json", "number,state,stateReason,body,title"/);
});

test("CLI argument parsing", () => {
  assert.deepEqual(parseArgs(["run", "--repo", "o/r", "--run-id", "5", "--dry-run"]), { cmd: "run", repo: "o/r", runId: "5", dryRun: true });
  assert.throws(() => parseArgs(["run", "stray"]));
});

test("the watcher workflow is reusable by reference and runs on this repo's failed CI", () => {
  const wf = readFileSync(join(root, ".github/workflows/intermittent-test-watcher.yml"), "utf8");
  assert.match(wf, /^\s+workflow_call:/m, "other repos adopt it with `uses: nanobpm/nano-bpm/.github/workflows/intermittent-test-watcher.yml@main`");
  assert.match(wf, /^\s+workflow_run:/m);
  assert.match(wf, /conclusion == 'failure'/);
  assert.match(wf, /issues: write/);
  assert.match(wf, /scripts\/intermittent-tests\.mjs run/);
  assert.ok(wf.includes(LABEL) || wf.includes("intermittent-tests.mjs"));
});

// Drift guard: every workflow in this repo that runs a test runner must be in
// the watcher's `workflow_run.workflows` list, or explicitly excluded below.
const UNWATCHED_TEST_WORKFLOWS = new Map([
  // Release pipelines run tests as a publish gate on a tag; a red release is
  // looked at by a human, it is not hidden by a later push.
  ["release-ai-assert-npm", "release gate"],
  ["release-engine-testkit-npm", "release gate"],
  ["release-nano-app-schema-npm", "release gate"],
  ["release-nano-bernd-jvm", "release gate"],
  ["release-nano-bernd-npm", "release gate"],
  // Runs `mvn --version` only (for its cache key); it runs no tests (#3087).
  ["Cache keepalive", "no tests: cache upkeep"],
]);

test("every test-running workflow is watched (or explicitly excluded)", () => {
  const dir = join(root, ".github/workflows");
  const wf = readFileSync(join(dir, "intermittent-test-watcher.yml"), "utf8");
  const watched = new Set(watchedWorkflows(wf));
  assert.ok(watched.size > 0, "watcher must list workflow_run.workflows");
  const runner = /^[^#\n]*\b(cargo nextest|nextest run|cargo test|node --test|npm test|npm run test|vitest|mvn )/m;
  const missing = [];
  for (const f of readdirSync(dir).filter((n) => /\.ya?ml$/.test(n)).sort()) {
    if (f === "intermittent-test-watcher.yml") continue;
    const src = readFileSync(join(dir, f), "utf8");
    if (!runner.test(src)) continue;
    const name = src.match(/^name:\s*(.+?)\s*$/m)?.[1].replace(/^["']|["']$/g, "");
    assert.ok(name, `${f} has no top-level name:`);
    if (!watched.has(name) && !UNWATCHED_TEST_WORKFLOWS.has(name)) missing.push(`${f} (${name})`);
  }
  assert.deepEqual(missing, [], "add these to intermittent-test-watcher.yml workflow_run.workflows or to UNWATCHED_TEST_WORKFLOWS");
  for (const name of watched) {
    const exists = readdirSync(dir).some((f) => new RegExp(`^name:\\s*["']?${name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}["']?\\s*$`, "m").test(readFileSync(join(dir, f), "utf8")));
    assert.ok(exists, `watched workflow "${name}" does not exist`);
  }
});

// --- Review round 2 (https://github.com/nanobpm/nano-bpm/pull/2532) ---

test("JUnit: node:test nested suites keep the same `suite > leaf` identity as TAP", () => {
  const xml = `<testsuites><testsuite name="outer"><testsuite name="inner">
    <testcase name="leaf fails" classname="test" file="/home/runner/work/r/r/git.test.mjs"><failure/></testcase>
  </testsuite></testsuite>
  <testsuite name="other"><testcase name="leaf fails" classname="test" file="/home/runner/work/r/r/git.test.mjs"><failure/></testcase></testsuite></testsuites>`;
  assert.deepEqual(
    parseJunit(xml).map((t) => t.name),
    ["outer > inner > leaf fails", "other > leaf fails"],
  );
});

test("JUnit: nextest library binaries (no `::`) keep the nextest identity of the log parser", () => {
  const xml = `<testsuites name="nextest-run"><testsuite name="nanobpmn-engine-core">
    <testcase name="engine::join_guard::tests::ready" classname="nanobpmn-engine-core"><failure/></testcase></testsuite></testsuites>`;
  const fromLog = parseNextestLog("FAIL [ 1.0s] nanobpmn-engine-core engine::join_guard::tests::ready");
  assert.deepEqual(parseJunit(xml), fromLog);
});

test("logs: cargo test, node spec reporter and vitest failures are collected", () => {
  const cargo = [
    "test engine::tests::ok ... ok",
    "test engine::join_guard::tests::ready ... FAILED",
    "failures:",
    "    engine::join_guard::tests::ready",
  ].join("\n");
  assert.deepEqual(parseLog(cargo), [
    { name: "engine::join_guard::tests::ready", framework: "cargo", binary: null, test: "engine::join_guard::tests::ready", file: null },
  ]);
  const spec = [
    "\u2714 passes (1.2ms)",
    "\u2716 failing tests:",
    "",
    "test at /home/runner/work/r/r/scripts/a.test.mjs:12:1",
    "\u2716 a breaks (3.1ms)",
    "  AssertionError: x",
  ]
    .map((l) => P + l)
    .join("\n");
  assert.deepEqual(parseLog(spec), [{ name: "a breaks", framework: "node", file: "scripts/a.test.mjs" }]);
  const vitest = P + "\u001b[31m FAIL \u001b[39m src/lib/x.test.ts > suite > does it";
  assert.deepEqual(parseLog(vitest), [{ name: "src/lib/x.test.ts > suite > does it", framework: "vitest", file: "src/lib/x.test.ts" }]);
});

test("classify: an inline unit-test module is tied to its crate root (main.rs / lib.rs)", () => {
  const bin = parseNextestLog(
    "FAIL [ 1.0s] nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server clustered_startup_tests::idle_tick",
  )[0];
  assert.equal(classify(bin, ["server/src/main.rs"]).intermittent, false);
  const lib = parseNextestLog("FAIL [ 1.0s] nanobpmn-engine-core engine::x::tests::y")[0];
  assert.equal(classify(lib, ["engine-core/src/lib.rs"]).intermittent, false);
  const cargo = parseLog("test engine::x::tests::y ... FAILED")[0];
  assert.equal(classify(cargo, ["engine-core/src/engine/x.rs"]).intermittent, false);
  assert.equal(classify(cargo, ["engine-core/src/lib.rs"]).intermittent, false);
});

test("classify: unknown changed files (null) fail closed", () => {
  assert.throws(() => classify(T, null), /changed files/);
});

test("watcher: an explicit run-id input runs the job whatever the caller's event, and runs drain missed failures", () => {
  const wf = readFileSync(join(root, ".github/workflows/intermittent-test-watcher.yml"), "utf8");
  assert.doesNotMatch(wf, /github\.event_name == 'workflow_call'/);
  assert.match(wf, /inputs\.run-id != ''/);
  assert.match(wf, /--drain-days/);
  assert.deepEqual(parseArgs(["run", "--repo", "o/r", "--run-id", "5", "--drain-days", "2"]).drainDays, "2");
});

test("drainRuns: a MissingScriptsDepsError is rethrown, not downgraded to a warning (#3248)", () => {
  const logs = [];
  assert.throws(
    () =>
      drainRuns({
        runs: [{ databaseId: 2, workflowName: "CI" }],
        triggerId: 1,
        workflows: ["CI"],
        process: () => {
          throw new MissingScriptsDepsError("missing");
        },
        log: (m) => logs.push(m),
      }),
    MissingScriptsDepsError,
  );
  assert.deepEqual(logs, []);
});

test("drainRuns: oldest first, skips trigger/unwatched workflows, reprocesses recorded runs, isolates errors", () => {
  const runs = [5, 4, 3, 2, 1].map((databaseId) => ({ databaseId, workflowName: databaseId === 2 ? "Other" : databaseId === 4 ? "RF=3" : "CI" }));
  const seen = [];
  const logs = [];
  const failed = drainRuns({
    runs, triggerId: "5", workflows: ["CI", "RF=3"], log: (m) => logs.push(m),
    process: (id) => { seen.push(id); if (id === 1) throw new Error("compare unavailable"); },
  });
  // Run 3 may already be listed in one issue after a partial write; it is
  // reprocessed (planUpsert no-ops what is already listed).
  assert.deepEqual(seen, [1, 3, 4]);
  assert.deepEqual(failed, [1]);
  assert.match(logs[0], /run 1 failed: compare unavailable/);
});

test("run: a drained run that throws only warns; it never fails the watcher", () => {
  const src = readFileSync(join(root, "scripts/intermittent-tests.mjs"), "utf8");
  const drain = src.slice(src.indexOf("if (o.drainDays)"), src.indexOf("if (o.drainDays)") + 1500);
  assert.doesNotMatch(drain, /throw new Error\(`drain/);
  assert.match(drain, /::warning::drain/);
});

test("planUpsert: reprocessing a partially recorded run fills only the missing test", () => {
  const run = { url: "https://github.com/o/r/actions/runs/3", branch: "b", sha: "s", event: "push", date: "d" };
  const a = { name: "A", framework: "node", file: null };
  const issues = [{ number: 1, state: "OPEN", body: `${markerFor("A")}\n- ${run.url}` }];
  assert.equal(planUpsert(issues, a, run).action, "noop");
  assert.equal(planUpsert(issues, { ...a, name: "B" }, run).action, "create");
});

test("drainWorkflows: this repo drains every watched workflow; callers pass a list; trigger always included", () => {
  const wf = readFileSync(join(root, ".github/workflows/intermittent-test-watcher.yml"), "utf8");
  const ws = drainWorkflows({ trigger: "CI", watchFile: wf });
  assert.ok(ws.includes("RF=3 cluster tests (nightly)") && ws.includes("CI"));
  assert.ok(!ws.includes("Intermittent-test watcher"));
  assert.deepEqual(drainWorkflows({ trigger: "CI", list: "CI\nNightly" }), ["CI", "Nightly"]);
  assert.deepEqual(drainWorkflows({ trigger: "CI" }), ["CI"]);
  assert.match(wf, /--watch-file/);
  assert.match(wf, /watched-workflows/);
});

test("classify: a crate root only ties tests of its own crate", () => {
  const lib = parseNextestLog("FAIL [ 1.0s] nanobpmn-engine-core engine::x::tests::y")[0];
  assert.equal(classify(lib, ["server/src/main.rs"]).intermittent, true);
  assert.equal(classify(lib, ["server/src/lib.rs"]).intermittent, true);
  assert.equal(classify(lib, ["engine-core/src/main.rs"]).intermittent, true);
  const bin = parseNextestLog("FAIL [ 1.0s] nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server a::b")[0];
  assert.equal(classify(bin, ["engine-core/src/main.rs"]).intermittent, true);
  assert.equal(classify(bin, ["engine-core/src/lib.rs"]).intermittent, true);
  assert.equal(crateDirMatches("", "anything"), true);
  assert.equal(crateDirMatches("read-model", "nanobpmn_read_model"), true);
  assert.equal(crateDirMatches("model", "nanobpmn-read-model"), true);
  assert.equal(crateDirMatches("core", "nanobpmn-engine-core-x"), false);
});

test("parseJunit: Playwright journey failures carry their spec file; CI emits and uploads the report", () => {
  const xml = `<testsuites><testsuite name="journeys/a.spec.ts"><testcase name="does it" classname="journeys/a.spec.ts"><failure message="x"/></testcase></testsuite></testsuites>`;
  const [t] = parseJunit(xml);
  assert.deepEqual(t, { name: "journeys/a.spec.ts > does it", framework: "junit", file: "journeys/a.spec.ts" });
  assert.match(classify(t, ["console/e2e/journeys/a.spec.ts"]).reason, /touches the test file console\/e2e\/journeys\/a\.spec\.ts/);
  const generic = parseJunit(xml.replace(/journeys\/a\.spec\.ts/g, "journeys/index.spec.ts"))[0];
  assert.match(classify(generic, ["console/e2e/journeys/index.spec.ts"]).reason, /touches the test file/);
  const cfg = readFileSync(join(root, "console/playwright.config.ts"), "utf8");
  assert.match(cfg, /"junit"/);
  const ci = readFileSync(join(root, ".github/workflows/ci.yml"), "utf8");
  assert.match(ci, /name: junit-journeys/);
});

test("drainWorkflows: caller list splits on newlines only, so names with commas survive", () => {
  assert.deepEqual(
    drainWorkflows({ trigger: "CI", list: "Kani (engine-core proofs, nightly)\r\nCI\n" }),
    ["Kani (engine-core proofs, nightly)", "CI"],
  );
});

test("node spec reporter: nested failures keep their `suite > leaf` identity (same as TAP/JUnit)", () => {
  const spec = [
    "\u25b6 S1",
    "  \u2716 leaf (1.15898ms)",
    "\u2716 S1 (2.847ms)",
    "\u25b6 S2",
    "  \u25b6 in",
    "    \u2716 leaf (5.59551ms)",
    "  \u2716 in (5.89855ms)",
    "\u2716 S2 (6.25364ms)",
    "\u2716 top (0.28122ms)",
    "\u2716 failing tests:",
    "",
    "test at scripts/a.test.mjs:2:24",
    "\u2716 leaf (1.15898ms)",
    "",
    "test at scripts/a.test.mjs:3:47",
    "\u2716 leaf (5.59551ms)",
    "",
    "test at scripts/a.test.mjs:4:1",
    "\u2716 top (0.28122ms)",
  ]
    .map((l) => P + l)
    .join("\n");
  assert.deepEqual(
    parseLog(spec).map((t) => t.name),
    ["S1 > leaf", "S2 > in > leaf", "top"],
  );
});

test("node spec reporter: each concatenated report resolves its own suite ancestry", () => {
  const report = (suite, file) => [
    `\u25b6 ${suite}`,
    "  \u2716 leaf (1.5ms)",
    `\u2716 ${suite} (2.0ms)`,
    "\u2716 failing tests:",
    "",
    `test at ${file}:2:3`,
    "\u2716 leaf (1.5ms)",
    "  AssertionError [ERR_ASSERTION]: boom",
  ];
  const one = report("A", "scripts/a.test.mjs").map((l) => P + l).join("\n");
  const two = report("B", "scripts/b.test.mjs").map((l) => P + l).join("\n");
  assert.deepEqual(parseLog(two).map((t) => t.name), ["B > leaf"]);
  // The second report's identity is the same whether or not another job failed first.
  assert.deepEqual(
    parseLog(one + "\n" + two).map((t) => t.name),
    ["A > leaf", "B > leaf"],
  );
});

test("classify: Rust stem and module ties do not cross crates", () => {
  const t = parseNextestLog("FAIL [ 1.0s] nanobpmn-engine-core::memory engine::group_owned_reads_each_owner_a_constant_number_of_times")[0];
  assert.equal(classify(t, ["server/crates/nano-server-storage/src/memory.rs"]).intermittent, true);
  assert.equal(classify(t, ["server/crates/nano-server-storage/src/engine/x.rs"]).intermittent, true);
  assert.equal(classify(t, ["engine-core/src/engine/memory.rs"]).intermittent, false);
  assert.equal(classify(t, ["engine-core/tests/memory.rs"]).intermittent, false);
});

test("changed files: a rename lists both the old and new path", () => {
  assert.match(FILES_JQ, /previous_filename/);
});

test("updateCommands: a recurrence reopens BEFORE recording the run, so a failed reopen stays retryable", () => {
  const cmds = updateCommands("o/r", { action: "update", number: 7, body: "b", reopen: true });
  assert.deepEqual(cmds.map(([a]) => a[1]), ["reopen", "edit"]);
  assert.deepEqual(updateCommands("o/r", { action: "update", number: 7, body: "b", reopen: false }).map(([a]) => a[1]), ["edit"]);
});

test("parseJunit: Maven Surefire failures map to their Java source; CI uploads the reports", () => {
  const xml = `<testsuite name="io.nano.FooTest"><testcase name="works" classname="io.nano.FooTest"><failure/></testcase></testsuite>`;
  const [t] = parseJunit(xml);
  assert.equal(t.file, "io/nano/FooTest.java");
  assert.equal(classify(t, ["clients/nano-bernd-jvm/src/test/java/io/nano/FooTest.java"]).intermittent, false);
  assert.equal(classify(t, ["clients/nano-bernd-jvm/src/main/java/io/nano/Foo.java"]).intermittent, false);
  assert.equal(classify(t, ["clients/nano-bernd-jvm/src/main/java/io/nano/Bar.java"]).intermittent, true);
  const ci = readFileSync(join(root, ".github/workflows/ci.yml"), "utf8");
  assert.match(ci, /name: junit-jvm\n\s+path: clients\/nano-bernd-jvm\/target\/surefire-reports\//);
});

// ---------------------------------------------------------------------------
// #2680: classes of real red the name-only classifier filed as intermittent.
// Every fixture is an excerpt of the real run that filed the false positive.
// ---------------------------------------------------------------------------

test("changeSource: a pull_request run with an empty pull_requests array is diffed as the whole PR, not its head commit", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47721985518 (#2596): the head commit
  // only touched tests; the PR (https://github.com/nanobpm/nano-bpm/pull/2593) added the
  // unregistered Kani harness two commits earlier.
  const sha = "50c116f1603b780a46e9728c995da3f20763b0b9";
  const run = { head_sha: sha, head_branch: "feat/m19-confirm-p0-2432", event: "pull_request", pull_requests: [] };
  const pulls = [{ number: 2593, head: { sha, ref: "feat/m19-confirm-p0-2432" }, base: { ref: "main" }, state: "open" }];
  assert.deepEqual(changeSource(run, pulls), { compare: `main...${sha}` });
  // A stacked PR is diffed against ITS base (epic branch), not the default branch.
  const stacked = [{ number: 2566, head: { sha: "06da", ref: "feat/phase2" }, base: { ref: "epic/security-provider" }, state: "open" }];
  assert.deepEqual(changeSource({ head_sha: "06da", head_branch: "feat/phase2", event: "pull_request", pull_requests: [] }, stacked), { compare: "epic/security-provider...06da" });
  // The payload's own PR still wins; no PR at all is a push: the head commit.
  assert.deepEqual(changeSource({ head_sha: "h", pull_requests: [{ base: { sha: "b" } }] }, pulls), { compare: "b...h" });
  assert.deepEqual(changeSource({ head_sha: "h", pull_requests: [] }, []), { commit: "h" });
});

test("changeSource: a push/merge_group/schedule run on main is its head commit, never the merged PR's empty main...sha diff", () => {
  const sha = "abc123";
  const merged = [{ number: 1, head: { sha: "other", ref: "feat/x" }, base: { ref: "main" }, state: "closed" }];
  for (const event of ["push", "merge_group", "schedule", undefined]) {
    assert.deepEqual(changeSource({ head_sha: sha, head_branch: "main", event, pull_requests: [] }, merged), { commit: sha });
  }
  // A pull_request run never falls back to an unrelated PR, nor to its head commit alone.
  assert.deepEqual(changeSource({ head_sha: sha, head_branch: "feat/y", event: "pull_request", pull_requests: [] }, merged), { unknown: true });
  // A closed PR with exactly this head: the whole-PR diff from its pinned base sha.
  const closedOwn = [{ head: { sha, ref: "feat/y" }, base: { ref: "main", sha: "base0" }, state: "closed" }];
  assert.deepEqual(changeSource({ head_sha: sha, head_branch: "feat/y", event: "pull_request", pull_requests: [] }, closedOwn), { compare: `base0...${sha}` });
  // Without a pinned base, the diff is unrecoverable: refuse, never one commit.
  const noBase = [{ head: { sha, ref: "feat/y" }, base: { ref: "main" }, state: "closed" }];
  assert.deepEqual(changeSource({ head_sha: sha, head_branch: "feat/y", event: "pull_request", pull_requests: [] }, noBase), { unknown: true });
});

test("classify: a composite action ties only a run whose workflow uses it", () => {
  const t = { name: "latch", framework: "nextest", binary: "nano-server::latch", test: "latch_holds" };
  const wf = "jobs:\n  test:\n    steps:\n      - uses: ./.github/actions/rust-setup\n";
  assert.equal(classify(t, [".github/actions/site-build/action.yml"], { workflowPath: ".github/workflows/ci.yml", workflowSource: wf }).intermittent, true);
  assert.equal(classify(t, [".github/actions/rust-setup/action.yml"], { workflowPath: ".github/workflows/ci.yml", workflowSource: wf }).intermittent, false);
  assert.equal(classify(t, [".github/actions/rust/action.yml"], { workflowPath: ".github/workflows/ci.yml", workflowSource: wf }).intermittent, true, "prefix of a used action");
});

test("classify: a workspace lockfile ties its member crates", () => {
  const t = { name: "guard", framework: "nextest", binary: "nano-tls::provider_guard", test: "g" };
  const repoFiles = ["server/Cargo.toml", "server/crates/nano-tls/Cargo.toml", "engine-core/Cargo.toml"];
  assert.equal(classify(t, ["server/Cargo.lock"], { repoFiles }).intermittent, false);
  assert.equal(classify(t, ["engine-core/Cargo.lock"], { repoFiles }).intermittent, true);
});

test("failureExcerpt: a leaf shared by two failing node tests yields no excerpt", () => {
  const log = ["\u2716 leaf (1ms)", "  a/changed.mjs broke", "\u2714 other"].join("\n");
  const a = { name: "A > leaf", framework: "node", file: "a.test.mjs" };
  const b = { name: "B > leaf", framework: "node", file: "b.test.mjs" };
  assert.equal(failureExcerpt(log, b, [a, b]), "");
  assert.match(failureExcerpt(log, b, [b]), /changed/);
  // Same full name, different files: still two tests, still ambiguous.
  const a2 = { name: "leaf", framework: "junit", file: "a/one.test.mjs" };
  const b2 = { name: "leaf", framework: "junit", file: "b/two.test.mjs" };
  assert.equal(failureExcerpt(log, a2, [a2, b2]), "");
  assert.equal(failureExcerpt(log, b2, [a2, b2]), "");
});

test("upsert: same-named failures in different files get distinct issues (#2680)", () => {
  const a = { name: "leaf", framework: "junit", file: "a/one.test.mjs" };
  const b = { name: "leaf", framework: "junit", file: "b/two.test.mjs" };
  const issues = [];
  const pa = planUpsert(issues, a, run(1));
  assert.equal(pa.action, "create");
  issues.push({ number: 1, state: "OPEN", body: pa.body });
  assert.equal(planUpsert(issues, b, run(1)).action, "create");
  assert.equal(planUpsert(issues, a, run(1)).action, "noop");
  issues.push({ number: 2, state: "OPEN", body: planUpsert(issues, b, run(1)).body });
  // A file-less recurrence matching several same-named issues is ambiguous: fresh issue.
  assert.equal(planUpsert(issues, { name: "leaf", framework: "cargo" }, run(2)).action, "create");
});

test("upsert: a JUnit run then a log-only recurrence update one issue, either order (#2680)", () => {
  const filed = { name: "leaf", framework: "junit", file: "a/one.test.mjs" };
  const bare = { name: "leaf", framework: "cargo" };
  const i1 = [{ number: 1, state: "CLOSED", body: planUpsert([], filed, run(1)).body }];
  const p1 = planUpsert(i1, bare, run(2));
  assert.equal(p1.action, "update");
  assert.equal(p1.number, 1);
  assert.equal(p1.reopen, true);
  const i2 = [{ number: 2, state: "OPEN", body: planUpsert([], bare, run(1)).body }];
  assert.equal(planUpsert(i2, filed, run(2)).number, 2);
});

test("classifyFailures: a group keeps a file supplied by any alias (#2680)", () => {
  const out = classifyFailures([{ name: "m::leaf", framework: "junit" }, { name: "m::leaf", framework: "junit", file: "a/one.rs" }], () => ({ intermittent: true }));
  assert.equal(out.length, 1);
  assert.equal(out[0].t.file, "a/one.rs");
});

test("classify: a change to the run's own workflow or a composite action is the change's own red", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/48011071822 (#2685): the PR added a workflow.
  const t = { name: "Dependabot auto-queue workflow triggers and conditions (#2483)", framework: "node", file: "console/scripts/merge-gates.test.mjs" };
  const changed = [".github/workflows/ci.yml", ".github/workflows/security-gate-check.yml", "scripts/security-gate.mjs"];
  assert.equal(classify(t, changed).intermittent, true, "name-only: no tie");
  assert.equal(classify(t, changed, { workflowPath: ".github/workflows/ci.yml" }).intermittent, false);
  // https://github.com/nanobpm/nano-bpm/actions/runs/47723397376 (#2597, #2598): a composite action.
  const g = { name: "cache-bearing composite actions gate every cache step on the ci scope and forward it", framework: "node", file: "scripts/workflow-hardening.test.mjs" };
  assert.equal(classify(g, [".github/actions/site-build/action.yml"], { workflowPath: ".github/workflows/ci.yml", workflowSource: "      - uses: ./.github/actions/site-build\n" }).intermittent, false);
  assert.equal(classify(g, ["docs/x.md"], { workflowPath: ".github/workflows/ci.yml" }).intermittent, true);
});

const NEXTEST_GUARD_LOG = [
  "server (test)\tTest\t2026-12-07T14:12:38.5176278Z         FAIL [   0.056s] (1634/2849) nano-tls::provider_guard no_first_party_crate_enables_the_ring_provider",
  "server (test)\tTest\t2026-12-07T14:12:38.5181024Z   stderr ───",
  "server (test)\tTest\t2026-12-07T14:12:38.5181630Z     thread 'no_first_party_crate_enables_the_ring_provider' (9193) panicked at crates/nano-tls/tests/provider_guard.rs:327:5:",
  "server (test)\tTest\t2026-12-07T14:12:38.5182460Z     first-party crates enable the rustls `ring` provider; use aws-lc-rs via nano_tls (#2451):",
  'server (test)\tTest\t2026-12-07T14:12:38.5183249Z     /home/runner/work/nano-bpm/nano-bpm/server/crates/nano-server-net/Cargo.toml: reqwest: "rustls-tls"',
  "server (test)\tTest\t2026-12-07T14:12:38.5184499Z   Cancelling due to test failure: 3 tests still running",
  "server (test)\tTest\t2026-12-07T14:12:38.6000000Z         PASS [   0.292s] (1635/2849) nano-server-storage varspill::tests::x /home/runner/work/nano-bpm/nano-bpm/docs/x.md",
].join("\n");

const SPEC_GUARD_LOG = [
  "wasm\tUNKNOWN STEP\t2026-12-08T03:32:19.6100000Z \u2716 failing tests:",
  "wasm\tUNKNOWN STEP\t2026-12-08T03:32:19.6108760Z test at scripts/clippy-matrix.test.mjs:35:1",
  "wasm\tUNKNOWN STEP\t2026-12-08T03:32:19.6109492Z \u2716 the live matrix covers every production crate, feature and cfg, and ci.yml runs it (3222.872217ms)",
  "wasm\tUNKNOWN STEP\t2026-12-08T03:32:19.6109972Z   AssertionError [ERR_ASSERTION]: Expected values to be strictly deep-equal:",
  "wasm\tUNKNOWN STEP\t2026-12-08T03:32:19.6111307Z   +   'engine-core/src/engine/fanout_budget.rs: #[cfg(kani)] is compiled by no clippy-matrix entry for engine-core'",
  "wasm\tUNKNOWN STEP\t2026-12-08T03:32:19.6111912Z   - []",
  "wasm\tUNKNOWN STEP\t2026-12-08T03:32:19.6200000Z \u2714 every entry denies warnings and is runnable (0.680675ms)",
].join("\n");

test("classify: a whole-tree guard whose failure output names a changed file is the change's own red", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47837644028 (#2615): the PR's Cargo.toml.
  const [t] = parseNextestLog(NEXTEST_GUARD_LOG);
  const excerpt = failureExcerpt(NEXTEST_GUARD_LOG, t);
  assert.match(excerpt, /nano-server-net\/Cargo\.toml/);
  assert.doesNotMatch(excerpt, /docs\/x\.md/, "the excerpt stops at the next test result");
  const changed = ["server/crates/nano-server-net/Cargo.toml", "server/crates/nano-server-net/src/security/oidc.rs"];
  assert.equal(classify(t, changed).intermittent, true, "name-only: no tie");
  assert.equal(classify(t, changed, { excerpt }).intermittent, false);
  assert.equal(classify(t, ["docs/x.md"], { excerpt }).intermittent, true);
  // https://github.com/nanobpm/nano-bpm/actions/runs/47978575097 (#2554): a new #[cfg(kani)] file.
  const spec = parseLog(SPEC_GUARD_LOG).find((x) => x.name.startsWith("the live matrix"));
  const ex2 = failureExcerpt(SPEC_GUARD_LOG, spec);
  assert.equal(classify(spec, ["engine-core/src/engine/fanout_budget.rs"], { excerpt: ex2 }).intermittent, false);
  assert.equal(classify(spec, ["engine-core/src/engine/fanout.rs"], { excerpt: ex2 }).intermittent, true, "a path prefix is not the path");
});

test("classify: every #2554 run named a file its own change added (server and engine-core paths)", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47613064059 (security/chain.rs) and
  // https://github.com/nanobpm/nano-bpm/actions/runs/47406518119 (start_dispatch_redelivery.rs):
  // the guard reports a new cfg in a file the PR added, so the red is the change's own, not intermittent.
  for (const path of [
    "server/crates/nano-server-net/src/security/chain.rs",
    "engine-core/src/engine/tests/start_dispatch_redelivery.rs",
  ]) {
    const log = SPEC_GUARD_LOG.replace("engine-core/src/engine/fanout_budget.rs", path);
    const spec = parseLog(log).find((x) => x.name.startsWith("the live matrix"));
    const excerpt = failureExcerpt(log, spec);
    assert.equal(classify(spec, [path], { excerpt }).intermittent, false, path);
    assert.equal(classify(spec, ["docs/x.md"], { excerpt }).intermittent, true, path);
  }
});

test("namesPath: whole paths only, repo-relative or under the runner checkout", () => {
  assert.equal(namesPath("/home/runner/work/r/r/Cargo.toml: x", "Cargo.toml"), true);
  assert.equal(namesPath("/home/runner/work/r/r/server/Cargo.toml: x", "Cargo.toml"), false);
  assert.equal(namesPath("'engine-core/src/a.rs: x'", "engine-core/src/a.rs"), true);
  assert.equal(namesPath("engine-core/src/a.rs.bak", "engine-core/src/a.rs"), false);
});

test("classify: a dependency bump of the test's own package is the change's own red", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47366942367 (#2548-#2552): dmn-moddle bump,
  // node ran from spec-app/ so the failing file is named package-relative.
  const t = { name: "test/feel.test.mjs", framework: "node", file: "test/feel.test.mjs" };
  const changed = ["spec-app/package-lock.json", "spec-app/package.json"];
  assert.equal(classify(t, changed).intermittent, true, "name-only: no tie");
  assert.equal(classify(t, changed, { repoFiles: ["spec-app/test/feel.test.mjs"] }).intermittent, false);
  assert.equal(classify(t, ["website/package.json"], { repoFiles: ["spec-app/test/feel.test.mjs"] }).intermittent, true, "another package's bump");
  // https://github.com/nanobpm/nano-bpm/actions/runs/47367079826 (#2553): website markdown-it bump.
  const w = { name: "website markdown-it is pinned to the console's (one renderer, one version)", framework: "node", file: "website/build.test.mjs" };
  assert.equal(classify(w, ["website/package.json"], {}).intermittent, false);
  // A crate's own manifest ties its tests; another crate's does not.
  const [r] = parseNextestLog("FAIL [ 1.0s] nano-tls::provider_guard x");
  assert.equal(classify(r, ["server/crates/nano-tls/Cargo.toml"], {}).intermittent, false);
  assert.equal(classify(r, ["engine-core/Cargo.toml"], {}).intermittent, true);
});

test("classify: a guard whose source names a sibling of a changed file is the change's own red", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47721985518 (#2596): the guard reads
  // formal/kani/check.sh; the PR added a harness and touched formal/kani/README.md.
  const [t] = parseNextestLog("FAIL [ 0.1s] nanobpmn-engine-core::kani_harness_registry every_kani_harness_is_registered_in_check_sh");
  const repoFiles = ["engine-core/tests/kani_harness_registry.rs", "formal/kani/check.sh"];
  assert.equal(testSourcePath(t, repoFiles), "engine-core/tests/kani_harness_registry.rs");
  const source = '//! `formal/kani/check.sh`\nlet s = fs::read_to_string(root.join("../formal/kani/check.sh"));';
  const changed = ["engine-core/src/engine/resource_deletion/kani_proofs.rs", "formal/kani/README.md"];
  assert.equal(classify(t, changed).intermittent, true, "name-only: no tie");
  assert.equal(classify(t, changed, { repoFiles, source }).intermittent, false);
  assert.equal(classify(t, ["formal/tla/x.tla"], { repoFiles, source }).intermittent, true);
  assert.deepEqual(referencedPaths('x("../formal/kani/check.sh")'), ["formal/kani/check.sh"]);
});

test("classify: a kani harness added under server/crates is the registry guard's own red", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47987126101 (#2596): the PR added
  // cluster_tls kani harnesses in server/crates/nano-server-net without registering them in
  // formal/kani/check.sh. The guard scans `../server/crates`, so the change is its subject.
  const [t] = parseNextestLog("FAIL [ 0.2s] nanobpmn-engine-core::kani_harness_registry every_kani_harness_is_registered_in_check_sh");
  const repoFiles = ["engine-core/tests/kani_harness_registry.rs", "formal/kani/check.sh"];
  const source = readFileSync(new URL("../engine-core/tests/kani_harness_registry.rs", import.meta.url), "utf8");
  const changed = ["server/crates/nano-server-net/src/cluster_tls_kernel.rs"];
  assert.equal(classify(t, changed).intermittent, true, "name-only: no tie");
  assert.equal(classify(t, changed, { repoFiles, source }).intermittent, false);
  assert.equal(classify(t, ["console/src/App.tsx"], { repoFiles, source }).intermittent, true);
});

test("nextest log: coloured FAIL lines keep their binary id, and the echoed libtest line is not a second test", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47721985518 (#2596 tracked the bare name)
  // and https://github.com/nanobpm/nano-bpm/actions/runs/47243175887 (#2543 + #2544: one failure, two issues).
  const E = "engine-core (clippy + test)\tUNKNOWN STEP\t2026-12-07T00:25:36.2677089Z ";
  const log = [
    // GitHub's log download spells ESC as the literal two characters `^[`.
    `${E}^[[31;1m        FAIL^[[0m [   0.096s] (2316/2479) ^[[35;1mnanobpmn-engine-core::kani_harness_registry^[[0m ^[[34;1mevery_kani_harness_is_registered_in_check_sh^[[0m`,
    `${E}    test every_kani_harness_is_registered_in_check_sh ... FAILED`,
    `${E}    \u001b[0m\u001b[31;1mthread 'every_kani_harness_is_registered_in_check_sh' (8587) panicked at tests/kani_harness_registry.rs:56:5:\u001b[0m`,
  ].join("\n");
  assert.deepEqual(
    parseLog(log).map((t) => t.name),
    ["nanobpmn-engine-core::kani_harness_registry every_kani_harness_is_registered_in_check_sh"],
  );
  assert.equal(parseNextestLog("\u001b[31;1mFAIL\u001b[0m [ 1.0s] \u001b[35mc::t\u001b[0m x")[0].binary, "c::t", "a real ESC too");
  // Plain `cargo test` output (no nextest) is still collected.
  assert.deepEqual(parseLog(`${E}test a::b ... FAILED`).map((t) => t.name), ["a::b"]);
});

test("classify: a plain cargo-test failure that panics in tests/<x>.rs is an integration test, not tied to every crate root", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/47969908550 (#2557): the upgrade harness runs
  // only on PRs that touch server/src/main.rs, so a crate-root tie would hide every real recurrence.
  const U = "upgrade\tUNKNOWN STEP\t2026-12-08T02:26:37.4636440Z ";
  const log = [
    `${U}thread 'partition_log_deployments_survive_a_real_quiesced_upgrade' (14337) panicked at tests/upgrade_e2e.rs:1414:9:`,
    `${U}creates of after_upgrade through node 2 never covered every partition ([true, false, true])`,
    `${U}test partition_log_deployments_survive_a_real_quiesced_upgrade ... FAILED`,
  ].join("\n");
  const [t] = parseLog(log);
  const excerpt = failureExcerpt(log, t);
  assert.equal(classify(t, ["server/src/main.rs"]).intermittent, false, "no evidence: any crate root still counts");
  assert.equal(classify(t, ["server/src/main.rs"], { excerpt }).intermittent, true);
  assert.equal(classify(t, ["server/tests/upgrade_e2e.rs"], { excerpt }).intermittent, false);
});

test("classify: a composite action reached only through another action ties the run", () => {
  const t = { name: "latch", framework: "nextest", binary: "nano-server::latch", test: "latch_holds" };
  const wf = "jobs:\n  t:\n    steps:\n      - uses: ./.github/actions/site-build\n";
  const actions = {
    "site-build": "runs:\n  steps:\n    - uses: ./.github/actions/engine-wasm-pkg\n",
    "engine-wasm-pkg": "runs:\n  steps:\n    - uses: ./.github/actions/build-tools\n    - uses: ./.github/actions/site-build\n",
    "build-tools": "runs:\n  steps: []\n",
  };
  const src = harnessSource(wf, (n) => actions[n] ?? null);
  const ctx = { workflowPath: ".github/workflows/ci.yml", workflowSource: src };
  assert.equal(classify(t, [".github/actions/build-tools/action.yml"], ctx).intermittent, false, "transitive action");
  assert.equal(classify(t, [".github/actions/rust-setup/action.yml"], ctx).intermittent, true, "unreached action");
  // An unreadable action leaves the closure unknown: every action ties.
  assert.equal(harnessSource(wf, () => null), undefined);
  assert.equal(classify(t, [".github/actions/rust-setup/action.yml"], { workflowPath: ".github/workflows/ci.yml", workflowSource: harnessSource(wf, () => null) }).intermittent, false);
});

test("parseLog: a same-named cargo failure outside nextest's block stays visible (#2680)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::bin tests::round_trip",
    "--- STDOUT: crate-a::bin tests::round_trip ---",
    "test tests::round_trip ... FAILED",
    "PASS [ 0.1s] crate-a::bin tests::other",
    "test tests::round_trip ... FAILED",
  ].join("\n");
  assert.deepEqual(parseLog(log).map((t) => t.framework), ["nextest", "cargo"]);
  assert.deepEqual(parseLog(log.split("\n").slice(0, 4).join("\n")).map((t) => t.framework), ["nextest"]);
});

test("failureExcerpt: nextest panics are not cross-attributed between binaries (#2680)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::x tests::checks_state",
    "thread 'tests::checks_state' panicked at crate-a/src/a.rs:1:1",
    "FAIL [ 1.0s] crate-b::y tests::checks_state",
    "thread 'tests::checks_state' panicked at crate-b/src/changed.rs:1:1",
    "PASS [ 0.1s] crate-b::y tests::z",
  ].join("\n");
  const [a, b] = parseNextestLog(log);
  assert.doesNotMatch(failureExcerpt(log, a, [a, b]), /changed\.rs/);
  assert.match(failureExcerpt(log, b, [a, b]), /changed\.rs/);
});

test("classify: a package-lock bump ties a Playwright test reported relative to e2e/ (#2680)", () => {
  const t = { name: "rail.spec.ts > x", framework: "playwright", file: "rail.spec.ts" };
  assert.equal(classify(t, ["console/package-lock.json"], { repoFiles: ["console/e2e/rail.spec.ts"] }).intermittent, false);
  assert.equal(classify(t, ["website/package-lock.json"], { repoFiles: ["console/e2e/rail.spec.ts"] }).intermittent, true);
});

test("nextest final summary does not reopen a block over the next job's output (#2680)", () => {
  const body = [
    "FAIL [ 1.0s] crate-a::bin tests::round_trip",
    "test tests::round_trip ... FAILED",
    "PASS [ 0.1s] crate-a::bin tests::other",
    "------------",
    "Summary [ 2.0s] 2 tests run: 1 passed, 1 failed",
    "FAIL [ 1.0s] crate-a::bin tests::round_trip",
  ];
  const cargo = ["test tests::other_job ... FAILED", "thread 'tests::other_job' panicked at crate-b/src/changed.rs:1:1"];
  // Same section (plain log) and across a GitHub job/step boundary.
  for (const log of [
    [...body, ...cargo].join("\n"),
    [...body.map((l) => `nextest\tTest\t${l}`), ...cargo.map((l) => `cargo\tTest\t${l}`)].join("\n"),
  ]) {
    const found = parseLog(log);
    assert.deepEqual(found.map((t) => t.framework), ["nextest", "cargo"]);
    assert.doesNotMatch(failureExcerpt(log, found[0], found), /changed\.rs/);
    assert.match(failureExcerpt(log, found[0], found), /round_trip \.\.\. FAILED/);
  }
});

test("a nextest block ends at a job/step section change (#2680)", () => {
  const log = [
    "nextest\tTest\tFAIL [ 1.0s] crate-a::bin tests::t",
    "nextest\tTest\tthread 'tests::t' panicked at crate-a/src/a.rs:1:1",
    "cargo\tTest\ttest tests::u ... FAILED",
  ].join("\n");
  const found = parseLog(log);
  assert.deepEqual(found.map((t) => t.framework), ["nextest", "cargo"]);
  assert.doesNotMatch(failureExcerpt(log, found[0], found), /tests::u/);
});

// ---------------------------------------------------------------------------
// Age gate (#2531)
// ---------------------------------------------------------------------------

const NOW = Date.parse("2026-12-10T12:00:00Z");
const daysAgo = (d) => new Date(NOW - d * 86400000).toISOString();
const gateIo = (issues, closing = {}, metas = {}) => ({
  openIssues: () => issues,
  prMeta: (_r, n) => metas[n] ?? null,
  closingIssues: (_r, n) => closing[n] ?? [],
});
const mergifyMeta = (over = {}) => ({
  body: MERGIFY_BODY,
  authorLogin: "mergify[bot]",
  authorType: "Bot",
  headRepo: "o/r",
  headRef: "mergify/merge-queue/abc",
  ...over,
});

test("gate: no overdue intermittent-test issue passes", () => {
  const { plan, report } = runGate({ repo: "o/r", pr: 1, now: NOW, io: gateIo([{ number: 7, title: "t", createdAt: daysAgo(1) }]) });
  assert.equal(plan.ok, true);
  assert.match(report, /^ok:/m);
  assert.equal(runGate({ repo: "o/r", now: NOW, io: gateIo([]) }).plan.ok, true);
});

test("gate: an issue older than 3 days fails, listing its URL and age and saying not to retry", () => {
  const { plan, report } = runGate({ repo: "o/r", pr: 1, now: NOW, io: gateIo([{ number: 7, title: "Intermittent test: x", createdAt: daysAgo(3.5) }]) });
  assert.equal(plan.ok, false);
  assert.deepEqual(plan.overdue.map((o) => o.number), [7]);
  assert.match(report, /https:\/\/github\.com\/o\/r\/issues\/7 \(3\.5 days\)/);
  assert.match(report, /Fix the test or the code/);
  assert.match(report, /Do NOT retry/);
});

test("gate: an issue exactly at the 3-day boundary still passes; one millisecond later fails", () => {
  const at = new Date(NOW - 3 * 86400000).toISOString();
  assert.equal(planGate({ issues: [{ number: 1, createdAt: at }], now: NOW }).ok, true);
  assert.equal(planGate({ issues: [{ number: 1, createdAt: at }], now: NOW + 1 }).ok, false);
});

test("gate: a PR that closes the overdue issue is exempt for that issue only", () => {
  const issues = [
    { number: 7, title: "a", createdAt: daysAgo(5) },
    { number: 8, title: "b", createdAt: daysAgo(5) },
  ];
  const fix = runGate({ repo: "o/r", pr: 42, now: NOW, io: gateIo(issues.slice(0, 1), { 42: [7] }) });
  assert.equal(fix.plan.ok, true);
  assert.deepEqual(fix.plan.exempted, [7]);
  assert.match(fix.report, /issues\/7 is closed by this PR/);
  const partial = runGate({ repo: "o/r", pr: 42, now: NOW, io: gateIo(issues, { 42: [7] }) });
  assert.equal(partial.plan.ok, false);
  assert.deepEqual(partial.plan.overdue.map((o) => o.number), [8]);
});

const MERGIFY_BODY = [
  "- [#42](/o/r/pull/42) fix: the test \\(\\#2423\\)",
  "- [#43](/o/r/pull/43) other (#77)",
  "```yaml",
  "---",
  "checking_base_sha: abc",
  "pull_requests:",
  "  - number: 42",
  "    scopes: []",
  "  - number: 43",
  "    scopes: []",
  "queue_base_sha: abc",
  "...",
  "```",
].join("\n");

test("gate: the exemption follows a fix PR into the merge queue (native and Mergify batch)", () => {
  const issues = [{ number: 7, title: "a", createdAt: daysAgo(5) }];
  const native = runGate({ repo: "o/r", event: "merge_group", headRef: "gh-readonly-queue/main/pr-42-0123abcd", now: NOW, io: gateIo(issues, { 42: [7] }) });
  assert.equal(native.plan.ok, true);
  const mergify = runGate({
    repo: "o/r",
    pr: 99,
    event: "pull_request",
    headRef: "mergify/merge-queue/abc",
    now: NOW,
    io: gateIo(issues, { 42: [7] }, { 99: mergifyMeta() }),
  });
  assert.equal(mergify.plan.ok, true);
  // Only the structured metadata names members: a `#N` in a queued PR's title is not one.
  assert.deepEqual(gatePrNumbers({ repo: "o/r", pr: 99, meta: mergifyMeta() }).sort(), [42, 43, 99]);
  // Missing or empty metadata fails closed.
  assert.throws(() => gatePrNumbers({ repo: "o/r", pr: 99, meta: mergifyMeta({ body: "batch #42" }) }), /failing closed/);
  assert.throws(() => gatePrNumbers({ repo: "o/r", pr: 99, meta: mergifyMeta({ body: "pull_requests: []\n" }) }), /failing closed/);
  // An ordinary PR merely mentioning #42 in its body gets no exemption.
  assert.deepEqual(gatePrNumbers({ repo: "o/r", pr: 5, headRef: "feat/x", meta: null }), [5]);
});

test("gate: an ordinary PR cannot spoof a merge-queue exemption via its branch name or body", () => {
  const issues = [{ number: 7, title: "a", createdAt: daysAgo(5) }];
  // Native prefix on an ordinary pull_request event: the ref is user-controlled.
  const spoofNative = runGate({ repo: "o/r", pr: 5, event: "pull_request", headRef: "gh-readonly-queue/main/pr-42-0123abcd", now: NOW, io: gateIo(issues, { 42: [7] }) });
  assert.equal(spoofNative.plan.ok, false);
  // Native ref without the merge_group event (e.g. no PR number, other event) is not trusted either.
  assert.deepEqual(gatePrNumbers({ repo: "o/r", event: "push", headRef: "gh-readonly-queue/main/pr-42-0123abcd" }), []);
  // Mergify prefix + forged metadata body, but authored by a human.
  for (const over of [
    { authorLogin: "mallory", authorType: "User" },
    { authorLogin: "mergify[bot]", authorType: "User" },
    { headRepo: "mallory/r" },
    { headRef: "feat/x" },
  ]) {
    const r = runGate({ repo: "o/r", pr: 5, event: "pull_request", headRef: "mergify/merge-queue/x", now: NOW, io: gateIo(issues, { 42: [7] }, { 5: mergifyMeta(over) }) });
    assert.equal(r.plan.ok, false, JSON.stringify(over));
    assert.equal(isMergifyBatch("o/r", mergifyMeta(over)), false);
  }
  assert.equal(isMergifyBatch("o/r", null), false);
});

test("gate: an unreadable issue list fails closed, never a silent pass", () => {
  const io = { ...gateIo([]), openIssues: () => { throw new Error("HTTP 502"); } };
  assert.throws(() => runGate({ repo: "o/r", pr: 1, now: NOW, io }), /cannot read the open intermittent-test issues.*failing closed.*HTTP 502/);
  assert.throws(() => planGate({ issues: undefined, now: NOW }), /refusing to pass/);
  // An unreadable creation time counts as overdue.
  assert.equal(planGate({ issues: [{ number: 1, createdAt: "garbage" }], now: NOW }).ok, false);
  // A failing closing-reference lookup propagates too.
  const io2 = { ...gateIo([]), closingIssues: () => { throw new Error("graphql down"); } };
  assert.throws(() => runGate({ repo: "o/r", pr: 1, now: NOW, io: io2 }), /graphql down/);
});

// Age from the latest reopen (#4533). These drive the real CLI with a fake `gh`
// on PATH, so they cover the query, its parsing, the decision and the exit code.
const reopenAt = (...days) => ({ nodes: days.map((d) => ({ createdAt: new Date(Date.now() - d * 86400000).toISOString() })) });
const gateNode = (number, createdDaysAgo, timelineItems) => ({
  number,
  title: `t${number}`,
  createdAt: new Date(Date.now() - createdDaysAgo * 86400000).toISOString(),
  timelineItems,
});
const gatePage = (nodes) => ({ data: { repository: { issues: { pageInfo: { hasNextPage: false, endCursor: null }, nodes } } } });
function gateCli(pages, { enforce = "true", ghFails = false } = {}) {
  const dir = mkdtempSync(join(tmpdir(), "intermittent-gate-"));
  try {
    writeFileSync(join(dir, "pages.json"), JSON.stringify(pages));
    writeFileSync(
      join(dir, "gh"),
      `#!${process.execPath}
const { readFileSync } = require("node:fs");
const args = process.argv.slice(2);
if (${ghFails}) { console.error("HTTP 502"); process.exit(1); }
const pages = JSON.parse(readFileSync(${JSON.stringify(join(dir, "pages.json"))}, "utf8"));
if (args[0] === "issue") console.log(JSON.stringify(pages.flatMap((p) => p.data.repository?.issues.nodes ?? [])));
else if (args.join(" ").includes("REOPENED_EVENT") && args.includes("--paginate")) console.log(JSON.stringify(pages));
else { console.error("unexpected gh call: " + args.join(" ")); process.exit(1); }
`,
    );
    chmodSync(join(dir, "gh"), 0o755);
    const env = { ...process.env, PATH: `${dir}${delimiter}${process.env.PATH}` };
    delete env.GITHUB_STEP_SUMMARY;
    const r = spawnSync(process.execPath, [join(root, "scripts/intermittent-tests.mjs"), "gate", "--repo", "o/r", "--enforce", enforce], { encoding: "utf8", env });
    return { code: r.status, out: r.stdout, err: r.stderr };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("gate: an old issue reopened an hour ago gets its 3 days again, and the report says so (#4533)", () => {
  const r = gateCli([gatePage([gateNode(7, 10, reopenAt(1 / 24))])]);
  assert.equal(r.code, 0, r.err);
  assert.match(r.out, /^ok:/m);
  assert.match(r.out, /issues\/7 .*counted from its last reopen/);
});

test("gate: an issue reopened 4 days ago fails, with its age counted from the reopen (#4533)", () => {
  const r = gateCli([gatePage([gateNode(7, 10, reopenAt(4))])]);
  assert.equal(r.code, 1);
  assert.match(r.out, /issues\/7 \(4\.0 days, counted from its last reopen at /);
  assert.match(r.err, /^::error::.*issues\/7 was last reopened more than 3 days ago/m);
});

test("gate: of several reopens the latest counts, whatever their order (#4533)", () => {
  assert.equal(gateCli([gatePage([gateNode(7, 10, reopenAt(8, 5, 1))])]).code, 0);
  assert.equal(gateCli([gatePage([gateNode(7, 10, reopenAt(1, 5, 8))])]).code, 0);
  assert.match(gateCli([gatePage([gateNode(7, 10, reopenAt(8, 5))])]).out, /\(5\.0 days, counted/);
});

test("gate: a never-reopened issue still ages from its creation, on every result page (#4533)", () => {
  assert.equal(gateCli([gatePage([gateNode(7, 1, reopenAt())])]).code, 0);
  const r = gateCli([gatePage([gateNode(7, 1, reopenAt())]), gatePage([gateNode(8, 10, reopenAt())])]);
  assert.equal(r.code, 1);
  assert.match(r.out, /issues\/8 \(10\.0 days\) t8/);
  assert.match(r.err, /issues\/8 is older than 3 days/);
  assert.doesNotMatch(r.out + r.err, /reopen/);
});

test("gate: an unreadable reopen time or issue list fails the enforced check and only warns report-only (#4533)", () => {
  // The issue is a day old: a fallback to its creation time would pass silently.
  const cases = {
    "no timeline": [gatePage([gateNode(7, 1, undefined)])],
    "null timeline": [gatePage([gateNode(7, 1, null)])],
    "null event": [gatePage([gateNode(7, 1, { nodes: [null] })])],
    "event without a time": [gatePage([gateNode(7, 1, { nodes: [{}] })])],
    "garbage time": [gatePage([gateNode(7, 1, { nodes: [{ createdAt: "garbage" }] })])],
  };
  for (const [name, pages] of Object.entries(cases)) {
    const r = gateCli(pages);
    assert.equal(r.code, 1, name);
    assert.match(r.err, /::error::.*failing closed.*last reopen time of issue #7/, name);
    const ro = gateCli(pages, { enforce: "false" });
    assert.equal(ro.code, 0, name);
    assert.match(ro.err, /::warning::.*last reopen time of issue #7/, name);
  }
  for (const r of [gateCli([{ data: { repository: null } }]), gateCli([], { ghFails: true })]) {
    assert.equal(r.code, 1);
    assert.match(r.err, /::error::.*cannot read the open intermittent-test issues.*failing closed/);
  }
});

test("gate: CI runs it as a required, never change-gated check (#2531)", () => {
  const ci = readFileSync(join(root, ".github/workflows/ci.yml"), "utf8");
  const job = ci.match(/\n  intermittent-tests-gate:\n([\s\S]*?)(?=\n  [\w-]+:\n)/);
  assert.ok(job, "ci.yml must define the intermittent-tests-gate job");
  assert.match(job[1], /name: intermittent-tests \(age gate\)/);
  assert.match(job[1], /scripts\/intermittent-tests\.mjs gate/);
  assert.doesNotMatch(job[1], /needs: changes/);
  // Report-only unless the repo variable opts in (enforcement is a separate decision).
  assert.match(job[1], /ENFORCE: \$\{\{ vars\.INTERMITTENT_GATE_ENFORCE \}\}/);
  assert.match(job[1], /--enforce "\$ENFORCE"/);
  const agents = readFileSync(join(root, "AGENTS.md"), "utf8");
  assert.match(agents, /"name": "intermittent-tests \(age gate\)"/);
});

test("gate: report-only by default — overdue issues warn and exit 0; enforced they fail", () => {
  const { plan, report } = runGate({ repo: "o/r", pr: 1, now: NOW, io: gateIo([{ number: 7, title: "t", createdAt: daysAgo(4) }]) });
  const ro = gateOutcome({ repo: "o/r", plan, report, enforce: false });
  assert.equal(ro.exitCode, 0);
  assert.match(ro.annotations[0], /^::warning::.*issues\/7/);
  assert.match(ro.summary, /report-only.*INTERMITTENT_GATE_ENFORCE=true/);
  assert.match(ro.summary, /issues\/7/);
  const en = gateOutcome({ repo: "o/r", plan, report, enforce: true });
  assert.equal(en.exitCode, 1);
  assert.match(en.annotations[0], /^::error::.*issues\/7/);
  const okPlan = runGate({ repo: "o/r", pr: 1, now: NOW, io: gateIo([]) });
  assert.equal(gateOutcome({ repo: "o/r", ...okPlan, enforce: true }).exitCode, 0);
});

test("gate: an unreadable issue list warns report-only and fails closed when enforced", () => {
  const error = new Error("gate: cannot read the open intermittent-test issues of o/r; failing closed: HTTP 502");
  assert.equal(gateOutcome({ repo: "o/r", error, enforce: false }).exitCode, 0);
  assert.match(gateOutcome({ repo: "o/r", error, enforce: false }).annotations[0], /^::warning::.*HTTP 502/);
  assert.equal(gateOutcome({ repo: "o/r", error, enforce: true }).exitCode, 1);
});

test("gate: --enforce accepts only true/false; unset is report-only; a typo is rejected", () => {
  assert.equal(parseEnforce(undefined), false);
  assert.equal(parseEnforce(""), false);
  assert.equal(parseEnforce("false"), false);
  assert.equal(parseEnforce("true"), true);
  for (const bad of ["TRUE", "yes", "1", "ture"]) assert.throws(() => parseEnforce(bad), /--enforce/);
});

test("a panic in a dependency's code is attributed to the triggering test, not the dependency (#2680)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::bin tests::uses_dep",
    "thread 'tests::uses_dep' panicked at crate-dep/src/lib.rs:42:5:",
    "called `Option::unwrap()` on a `None` value",
    "PASS [ 0.1s] crate-a::bin tests::other",
  ].join("\n");
  const found = parseLog(log);
  assert.deepEqual(found.map((t) => [t.framework, t.binary, t.test]), [["nextest", "crate-a::bin", "tests::uses_dep"]]);
  const excerpt = failureExcerpt(log, found[0], found);
  assert.match(excerpt, /crate-dep\/src\/lib\.rs/);
  // The change to the dependency ties the failure (real red, not intermittent).
  assert.equal(classify(found[0], ["crate-dep/src/lib.rs"], { excerpt }).intermittent, false);
  // An unrelated change leaves the test a suspect.
  assert.equal(classify(found[0], ["website/index.md"], { excerpt }).intermittent, true);
});

test("an independent cargo compile/test failure alongside nextest failures is reported, not suppressed (#2680)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "thread 'tests::t' panicked at crate-a/src/a.rs:1:1",
    "------------",
    "Summary [ 2.0s] 1 test run: 0 passed, 1 failed",
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "error[E0308]: mismatched types",
    " --> crate-b/src/b.rs:3:5",
    "error: could not compile `crate-b` (lib test) due to 1 previous error",
    "test tests::u ... FAILED",
    "thread 'tests::u' panicked at crate-c/src/c.rs:1:1",
  ].join("\n");
  const found = parseLog(log);
  assert.deepEqual(found.map((t) => t.framework), ["nextest", "cargo"]);
  // The compile error stays outside the nextest block (not swallowed into it).
  const mask = nextestBlockMask(log);
  const lines = log.split("\n");
  for (let i = 0; i < lines.length; i++) if (/error|tests::u/.test(lines[i])) assert.equal(mask[i], false, lines[i]);
  assert.doesNotMatch(failureExcerpt(log, found[0], found), /E0308|tests::u/);
});

test("a cargo failure's excerpt never reads a same-named nextest block of another job (#2680)", () => {
  const log = [
    "nextest\tTest\tFAIL [ 1.0s] crate-a::bin round_trip",
    "nextest\tTest\tthread 'round_trip' panicked at crate-a/src/changed.rs:1:1",
    "cargo\tTest\ttest round_trip ... FAILED",
    "cargo\tTest\tthread 'round_trip' panicked at crate-b/src/b.rs:1:1",
  ].join("\n");
  const found = parseLog(log);
  const cargo = found.find((t) => t.framework === "cargo");
  assert.ok(cargo);
  const excerpt = failureExcerpt(log, cargo, found);
  assert.doesNotMatch(excerpt, /changed\.rs/);
  assert.equal(classify(cargo, ["crate-a/src/changed.rs"], { excerpt }).intermittent, true);
});

test("a node:test excerpt matches the whole reported name, not a prefix of another (#2680)", () => {
  const log = ["\u2716 guard (1.2ms)", "  boom in a.mjs", "\u2716 guard extra (1.0ms)", "  see scripts/changed.mjs"].join("\n");
  const g = { name: "guard", framework: "node" };
  const gx = { name: "guard extra", framework: "node" };
  assert.doesNotMatch(failureExcerpt(log, g, [g, gx]), /changed\.mjs/);
  assert.match(failureExcerpt(log, gx, [g, gx]), /changed\.mjs/);
});

test("classify: an inferred cargo integration-test file ties to its crate manifest (#2680)", () => {
  const log = [
    "thread 'upgrades' (1) panicked at tests/upgrade_e2e.rs:10:9:",
    "test upgrades ... FAILED",
  ].join("\n");
  const [t] = parseLog(log);
  const excerpt = failureExcerpt(log, t);
  const repoFiles = ["server/Cargo.toml", "server/tests/upgrade_e2e.rs"];
  assert.equal(classify(t, ["server/Cargo.toml"], { excerpt, repoFiles }).intermittent, false);
  assert.equal(classify(t, ["other/Cargo.toml"], { excerpt, repoFiles }).intermittent, true);
});

test("failureExcerpt: an escaped TAP name matches its unescaped test name (#2680)", () => {
  const log = ["not ok 1 - guard \\#309", "  ---", "  error: see scripts/changed.mjs"].join("\n");
  const t = { name: "guard #309", framework: "node" };
  assert.match(failureExcerpt(log, t, [t]), /changed\.mjs/);
});

test("failureExcerpt: a module-qualified panic before FAILED is the test's own (#2680)", () => {
  const log = ["thread 'upgrade::checks_state' panicked at tests/upgrade_e2e.rs:3:1:", "boom", "test upgrade::checks_state ... FAILED"].join("\n");
  const [t] = parseLog(log);
  assert.match(failureExcerpt(log, t), /upgrade_e2e\.rs/);
  const other = ["thread 'checks_state' panicked at tests/x.rs:3:1:", "test upgrade::checks_state ... FAILED"].join("\n");
  assert.doesNotMatch(failureExcerpt(other, parseLog(other)[0]), /tests\/x\.rs/);
});

test("failureExcerpt: cargo scans stop at another test's panic and at a job boundary (#2680)", () => {
  const adjacent = [
    "thread 'alpha' panicked at src/a.rs:1:1:",
    "test alpha ... FAILED",
    "thread 'beta' panicked at src/changed.rs:1:1:",
    "test beta ... FAILED",
  ].join("\n");
  const found = parseLog(adjacent);
  const alpha = found.find((t) => t.name === "alpha");
  assert.doesNotMatch(failureExcerpt(adjacent, alpha, found), /changed\.rs/);
  const jobs = ["a\tTest\ttest alpha ... FAILED", "b\tTest\tsee src/changed.rs"].join("\n");
  const [a] = parseLog(jobs);
  assert.doesNotMatch(failureExcerpt(jobs, a), /changed\.rs/);
});

test("testSourcePath: an inferred cargo integration test finds its source (#2680)", () => {
  const log = ["thread 'upgrades' (1) panicked at tests/upgrade_e2e.rs:10:9:", "test upgrades ... FAILED"].join("\n");
  const [t] = parseLog(log);
  const excerpt = failureExcerpt(log, t);
  assert.equal(testSourcePath(t, ["server/tests/upgrade_e2e.rs"]), null);
  assert.equal(testSourcePath(inferredIdentity(t, excerpt), ["server/tests/upgrade_e2e.rs"]), "server/tests/upgrade_e2e.rs");
});

test("inferredIdentity: a cargo panic in a module below tests/ is an integration test (#4733)", () => {
  const inferred = (at) => {
    const log = [`thread 'crash::dies' (1) panicked at ${at}:10:9:`, "test crash::dies ... FAILED"].join("\n");
    const [t] = parseLog(log);
    return { t, excerpt: failureExcerpt(log, t), file: inferredIdentity(t, failureExcerpt(log, t)).file };
  };
  const { t, excerpt, file } = inferred("tests/standby_go_live/harness/node.rs");
  assert.equal(file, "tests/standby_go_live/harness/node.rs");
  assert.equal(classify(t, ["server/src/main.rs"], { excerpt }).intermittent, true, "no crate root holds it");
  assert.equal(classify(t, ["server/tests/standby_go_live/harness/node.rs"], { excerpt }).intermittent, false);
  // Unit tests, although their directory is called `tests`.
  for (const at of ["src/raft/tests/crash.rs", "crates/x/src/raft/tests/sub/crash.rs"]) assert.equal(inferred(at).file ?? null, null, at);
});

// #2680 review: one identity per test, and an ambiguous match fails closed.
test("a test reported under different identities in JUnit and the log maps to one identity", () => {
  const xml = `<testsuites><testsuite name="/home/runner/work/r/r/scripts/guard.test.mjs"><testcase name="guard rejects x" file="/home/runner/work/r/r/scripts/guard.test.mjs"><failure/></testcase></testsuite></testsuites>`;
  const junit = parseJunit(xml);
  const log = "not ok 1 - guard rejects x\n  ---\n  location: '/home/runner/work/r/r/scripts/guard.test.mjs:3:1'\n  ...\n";
  const fromLog = parseLog(log);
  assert.equal(junit.length, 1);
  assert.equal(fromLog.length, 1);
  assert.notEqual(junit[0].name, fromLog[0].name, "the two sources name it differently");
  const out = classifyFailures([...junit, ...fromLog], (t) => classify(t, ["scripts/guard.mjs"]));
  assert.equal(out.length, 1, "one identity, so at most one issue");
  assert.equal(out[0].c.intermittent, false, "the change touches the test's subject: a real failure");
});

test("one alias tied to the change keeps the whole test a real failure", () => {
  const a = { name: "suite > leaf", framework: "junit", file: null };
  const b = { name: "leaf", framework: "node", file: "x/leaf.test.mjs" };
  const out = classifyFailures([a, b], (t) => (t === a || t.name === a.name ? { intermittent: true, reason: "no tie" } : { intermittent: false, reason: "tied" }));
  assert.equal(out.length, 1);
  assert.deepEqual(out[0].c, { intermittent: false, reason: "tied" });
});

test("a cargo-test failure never merges with a same-named nextest failure of another job", () => {
  const log = [
    "nextest\tTest\tFAIL [ 1.0s] crate-a::bin round_trip",
    "nextest\tTest\tthread 'round_trip' panicked at crate-a/src/changed.rs:1:1",
    "cargo\tTest\ttest round_trip ... FAILED",
    "cargo\tTest\tthread 'round_trip' panicked at crate-b/src/b.rs:1:1",
  ].join("\n");
  const found = parseLog(log);
  const out = classifyFailures(found, (t) => classify(t, ["crate-a/src/changed.rs"], { excerpt: failureExcerpt(log, t, found) }));
  assert.equal(out.length, 2, "two invocations, two identities");
  assert.equal(out.find((o) => o.t.framework === "cargo").c.intermittent, true, "the unrelated cargo recurrence is kept");
});

test("two suites with the same leaf in one file stay separate identities", () => {
  const xml = `<testsuites><testsuite name="A"><testcase name="leaf" file="x/a.test.mjs"><failure/></testcase></testsuite><testsuite name="B"><testcase name="leaf" file="x/a.test.mjs"><failure/></testcase></testsuite></testsuites>`;
  const junit = parseJunit(xml);
  assert.equal(junit.length, 2);
  const out = classifyFailures(junit, () => ({ intermittent: true, reason: "x" }));
  assert.equal(out.length, 2, "each failure gets its own issue");
  const bare = classifyFailures([...junit, { name: "leaf", framework: "node", file: "x/a.test.mjs" }], () => ({ intermittent: true, reason: "x" }));
  assert.match(bare.find((o) => o.t.framework === "node").c.reason, /ambiguous/, "a leaf-only alias of either fails closed");
  const one = classifyFailures([junit[0], { name: "leaf", framework: "node", file: "x/a.test.mjs" }], () => ({ intermittent: true, reason: "x" }));
  assert.equal(one.length, 1, "a leaf-only alias of the one suite-qualified test merges");
});

test("two tests sharing a leaf name in different files stay separate identities", () => {
  const a = { name: "fails closed", framework: "node", file: "a/one.test.mjs" };
  const b = { name: "s > fails closed", framework: "junit", file: "b/two.test.mjs" };
  const out = classifyFailures([a, b], (t) => (t.name === a.name && t.file === a.file && t.binary === a.binary ? { intermittent: false, reason: "tied" } : { intermittent: true, reason: "x" }));
  assert.equal(out.length, 2);
  assert.equal(out.find((o) => o.t.file === "a/one.test.mjs").c.intermittent, false);
  assert.equal(out.find((o) => o.t.file === "b/two.test.mjs").c.intermittent, true, "classified independently");
});

test("two Rust tests sharing a path in different binaries stay separate identities", () => {
  const a = { name: "crate_a::it tests::works", framework: "nextest", binary: "crate_a::it", test: "tests::works", file: null };
  const b = { name: "crate_b::it tests::works", framework: "nextest", binary: "crate_b::it", test: "tests::works", file: null };
  const out = classifyFailures([a, b], (t) => (t.name === a.name && t.file === a.file && t.binary === a.binary ? { intermittent: false, reason: "tied" } : { intermittent: true, reason: "x" }));
  assert.equal(out.length, 2);
  assert.equal(out.find((o) => o.t.binary === "crate_b::it").c.intermittent, true, "the other crate's intermittent is kept");
});

test("an alias without a file that matches several tests is ambiguous and fails closed", () => {
  const n = { name: "leaf", framework: "junit", file: null };
  const out2 = classifyFailures([{ name: "leaf", framework: "node", file: "a.test.mjs" }, { name: "leaf", framework: "node", file: "b.test.mjs" }, n], () => ({ intermittent: true, reason: "x" }));
  const bare = out2.find((o) => !o.t.file);
  assert.equal(bare.c.intermittent, false);
  assert.match(bare.c.reason, /ambiguous/);
});

test("absolute-path test names map to the repo-relative identity on every runner layout", () => {
  for (const p of [
    "/home/runner/work/r/r/scripts/a.test.mjs",
    "/__w/r/r/scripts/a.test.mjs",
    "/opt/actions-runner/_work/r/r/scripts/a.test.mjs",
    "D:\\a\\r\\r\\scripts\\a.test.mjs",
    "file:///home/runner/work/r/r/scripts/a.test.mjs",
  ])
    assert.equal(relativeTestFile(p), "scripts/a.test.mjs", p);
  const t = canonicalTest({ name: "/__w/r/r/scripts/a.test.mjs", framework: "junit", file: "/__w/r/r/scripts/a.test.mjs" });
  assert.deepEqual([t.name, t.file], ["scripts/a.test.mjs", "scripts/a.test.mjs"]);
  assert.equal(classify({ name: "/__w/r/r/scripts/a.test.mjs", framework: "junit", file: "/__w/r/r/scripts/a.test.mjs" }, ["scripts/a.mjs"]).intermittent, false);
});

test("an absolute path outside any checkout is ambiguous: a real failure, never a suspect", () => {
  const c = classify({ name: "/srv/build/scripts/a.test.mjs", framework: "junit", file: "/srv/build/scripts/a.test.mjs" }, ["unrelated.md"]);
  assert.equal(c.intermittent, false);
  assert.match(c.reason, /ambiguous/);
  assert.equal(classify({ name: "/srv/x.test.mjs > case", framework: "node", file: null }, ["unrelated.md"]).intermittent, false);
});

// #2680 review round 4: alias merges are checked group-wide, and run collection keeps file-distinct aliases.
test("a partial alias never bridges conflicting suite ancestries", () => {
  const a = { name: "A > leaf", framework: "junit", file: null };
  const b = { name: "B > leaf", framework: "junit", file: "x/file.test.mjs" };
  const l = { name: "leaf", framework: "node", file: "x/file.test.mjs" };
  const out = classifyFailures([a, b, l], (t) => (t.name === b.name && t.file === b.file ? { intermittent: false, reason: "tied" } : { intermittent: true, reason: "x" }));
  const ofA = out.find((o) => o.t.name === "A > leaf");
  assert.ok(ofA, "A keeps its own identity");
  assert.notEqual(ofA.c.reason, "tied", "B's change-related failure never suppresses A");
});

test("a partial alias never bridges conflicting files", () => {
  const a = { name: "S > leaf", framework: "junit", file: "x/one.test.mjs" };
  const b = { name: "leaf", framework: "junit", file: null };
  const c = { name: "S > leaf", framework: "node", file: "x/two.test.mjs" };
  const out = classifyFailures([a, b, c], (t) => (t.name === c.name && t.file === c.file ? { intermittent: false, reason: "tied" } : { intermittent: true, reason: "x" }));
  const ofA = out.find((o) => o.t.file === "x/one.test.mjs");
  assert.ok(ofA);
  assert.notEqual(ofA.c.reason, "tied", "the other file's failure never suppresses this one");
});

test("run collection keeps file-distinct failures and richer log aliases", () => {
  const junit = [{ name: "leaf", framework: "junit", file: null }];
  const logged = [
    { name: "leaf", framework: "node", file: "a/one.test.mjs" },
    { name: "leaf", framework: "node", file: "b/two.test.mjs" },
  ];
  const got = collectFailures(junit, logged);
  assert.equal(got.length, 3, "no alias is dropped by name");
  assert.equal(collectFailures(junit, [...logged, ...logged]).length, 3, "exact duplicates collapse");
});

test("upsert: a filed failure adopting a file-less issue records its file, so a same-named test elsewhere gets its own issue", () => {
  const leaf = { name: "leaf", framework: "node" };
  const issues = [{ number: 11, state: "OPEN", body: issueBody(leaf, [run(1)]) }];
  const a = planUpsert(issues, { ...leaf, file: "a/one.test.mjs" }, run(2));
  assert.equal(a.action, "update");
  assert.equal(trackedFile({ body: a.body }), "a/one.test.mjs");
  issues[0].body = a.body;
  // Same run, other file: no longer the adopted issue.
  assert.equal(planUpsert(issues, { ...leaf, file: "b/two.test.mjs" }, run(2)).action, "create");
  // Run already listed: still adopts the file (no noop), without re-listing the run.
  const issues2 = [{ number: 12, state: "OPEN", body: issueBody(leaf, [run(3)]) }];
  const c = planUpsert(issues2, { ...leaf, file: "a/one.test.mjs" }, run(3));
  assert.equal(c.action, "update");
  assert.equal(trackedFile({ body: c.body }), "a/one.test.mjs");
  assert.equal(c.body.split(run(3).url).length, 2);
  issues2[0].body = c.body;
  assert.equal(planUpsert(issues2, { ...leaf, file: "a/one.test.mjs" }, run(3)).action, "noop");
  // CLOSED issue, run already listed: adopt the file but do NOT reopen (backfill revisits old runs).
  const closed = [{ number: 13, state: "CLOSED", body: issueBody(leaf, [run(4)]) }];
  const d = planUpsert(closed, { ...leaf, file: "a/one.test.mjs" }, run(4));
  assert.equal(d.action, "update");
  assert.equal(trackedFile({ body: d.body }), "a/one.test.mjs");
  assert.equal(d.reopen, false);
  // A new run on that closed issue still reopens it.
  assert.equal(planUpsert(closed, { ...leaf, file: "a/one.test.mjs" }, run(5)).reopen, true);
});

test("classify: a change to the app or a bundled file: package ties its Playwright spec (#2893)", () => {
  // The real misfiling: PR 2887 changed process-explorer/src and console/src
  // only; every call-activity-nav spec failed and was filed as intermittent.
  const t = {
    name: "call-activity-nav.spec.ts > call-activity parent↔child navigation › child breadcrumb links back to parent and root, and navigates up",
    framework: "playwright",
    file: "call-activity-nav.spec.ts",
  };
  const repoFiles = ["console/package.json", "console/playwright.config.ts", "console/e2e/call-activity-nav.spec.ts", "process-explorer/package.json", "website/package.json"];
  const manifest = JSON.stringify({ dependencies: { "@nanobpm/process-explorer": "file:../process-explorer", react: "^19" }, devDependencies: { "@nanobpm/engine-wasm": "file:../engine-wasm/pkg" } });
  const cfg = `import { defineConfig } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e" });`;
  const read = (p) => (p === "console/package.json" ? manifest : p === "console/playwright.config.ts" ? cfg : null);
  const subjectDirs = e2eSubjectDirs("console/e2e/call-activity-nav.spec.ts", repoFiles, read);
  assert.deepEqual(subjectDirs, ["console", "process-explorer", "engine-wasm/pkg"]);
  const ctx = { repoFiles, subjectDirs };
  assert.equal(classify(t, ["process-explorer/src/Explorer.tsx"], ctx).intermittent, false);
  assert.equal(classify(t, ["console/src/lib/explorerSource.ts"], ctx).intermittent, false);
  assert.equal(classify(t, ["website/src/index.ts"], ctx).intermittent, true);
  // Only a browser e2e test drives the whole app.
  assert.equal(classify({ ...t, framework: "vitest" }, ["process-explorer/src/Explorer.tsx"], ctx).intermittent, true);
  // An unreadable manifest still ties the spec's own package.
  assert.deepEqual(e2eSubjectDirs("console/e2e/call-activity-nav.spec.ts", repoFiles, (p) => (p.endsWith("playwright.config.ts") ? cfg : null)), ["console"]);
  // An unreadable config fails safe: the lookup throws (to failSafe: a real red).
  assert.throws(() => e2eSubjectDirs("console/e2e/call-activity-nav.spec.ts", repoFiles, () => null), /cannot determine/);
  // A named config variant (playwright.<name>.config.*) is recognized too (#2855).
  {
    const files = [...repoFiles, "console/playwright.tls.config.ts", "console/e2e-tls/login.spec.ts"];
    const tlsCfg = `import { defineConfig } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e-tls" });`;
    const r = (p) => (p === "console/playwright.tls.config.ts" ? tlsCfg : read(p));
    assert.deepEqual(e2eSubjectDirs("console/e2e-tls/login.spec.ts", files, r), ["console", "process-explorer", "engine-wasm/pkg"]);
    assert.deepEqual(e2eSubjectDirs("console/e2e/call-activity-nav.spec.ts", files, r), ["console", "process-explorer", "engine-wasm/pkg"]);
    assert.throws(() => e2eSubjectDirs("console/e2e-tls/login.spec.ts", files, (p) => (p === "console/playwright.tls.config.ts" ? null : read(p))), /cannot determine/);
  }
  // The TLS suite drives the Rust gateway: a gateway (or path-dep) source change is related (#2855).
  {
    // The tie is declared in the e2e package's own manifest (#3445).
    const m = JSON.stringify({ nanobpm: { e2eCrates: { "e2e-tls": "nanobpm-gateway-rest-server" } } });
    const rm = (p) => (p === "console/package.json" ? m : null);
    assert.equal(e2eSuiteCrate("console/e2e-tls/console-login.spec.ts", repoFiles, rm), "nanobpm-gateway-rest-server");
    assert.equal(e2eSuiteCrate("console/e2e/call-activity-nav.spec.ts", repoFiles, rm), undefined);
    assert.equal(e2eSuiteCrate("console/e2e-tlsx/a.spec.ts", repoFiles, rm), undefined);
    const cargo = {
      "server/Cargo.toml": `[package]\nname = "nanobpm-gateway-rest-server"\n[dependencies]\nnano-server-net = { path = "crates/nano-server-net" }\n`,
      "server/crates/nano-server-net/Cargo.toml": `[package]\nname = "nano-server-net"\n`,
      "website/Cargo.toml": `[package]\nname = "unrelated"\n`,
    };
    const files = [...repoFiles, ...Object.keys(cargo), "console/e2e-tls/console-login.spec.ts"];
    const crateDirs = rustPathDepDirs(e2eSuiteCrate("console/e2e-tls/console-login.spec.ts", repoFiles, rm), files, (p) => cargo[p] ?? null);
    const tls = { name: "console-login.spec.ts > login", framework: "junit", file: "console/e2e-tls/console-login.spec.ts" };
    const c = { repoFiles: files, subjectDirs: ["console"], crateDirs };
    assert.equal(classify(tls, ["server/src/security_gate.rs"], c).intermittent, false);
    assert.equal(classify(tls, ["server/crates/nano-server-net/src/security/session.rs"], c).intermittent, false);
    assert.equal(classify(tls, ["website/src/index.ts"], c).intermittent, true);
  }
  // A same-package non-browser junit test (node:test outside testDir) is not tied.
  assert.deepEqual(e2eSubjectDirs("console/src/lib/chunkReload.test.ts", repoFiles, read), []);
  const unit = { name: "chunkReload.test.ts > x", framework: "junit", file: "console/src/lib/chunkReload.test.ts" };
  const unitDirs = e2eSubjectDirs(unit.file, repoFiles, read);
  assert.equal(classify(unit, ["process-explorer/src/Explorer.tsx"], { repoFiles, subjectDirs: unitDirs }).intermittent, true);
  // The config is parsed (TypeScript compiler API), never scanned as text.
  const spec = "console/e2e/call-activity-nav.spec.ts";
  const unitF = "console/src/lib/chunkReload.test.ts";
  const withCfg = (c) => (p) => (p === "console/playwright.config.ts" ? c : p === "console/package.json" ? null : null);
  const tiedOnly = [
    `export default { // testDir: "./src",\n testDir: "./e2e" };`,
    `export default { /* testDir: "./src" */ testDir: "./e2e" };`,
    `export default { 'testDir': './e2e' };`,
    `export default { ["testDir"]: "./e2e" };`,
    `export default { "testDir": "./e2e", x: "// not a comment" };`,
    `const testDir = "./e2e";\nexport default { testDir };`,
    `const base = { testDir: "./src" };\nexport default { ...base, testDir: "./e2e" };`,
    String.raw`export default { testIgnore: /mobile\//, testDir: './e2e' };`,
    String.raw`export default { testMatch: [/a\/b/, /[/]x/], testDir: './e2e' };`,
    `export default { testDir: './e2e', metadata: { note: "testDir: ./src" } };`,
    "export default { testDir: './e2e', note: `testDir: './src'` };",
    // Review of PR 2920: a regex literal after `return` is not a string or a
    // comment; a scanner that mistook it lost track of the real testDir.
    String.raw`import { defineConfig } from "@playwright/test";
function ignored(p) { return /testDir: "\.\/src", '/.test(p); }
export default defineConfig({ testIgnore: ignored, testDir: "./e2e" });`,
    "const re = (x) => { return /[\"'`]/g.test(x) };\nexport default { testDir: \"./e2e\" };",
    `export default {\n  testDir: "./e2e"\n};`,
    `module.exports = { testDir: "./e2e" };`,
    `import { defineConfig, devices } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e", projects: [{ name: "c", use: { ...devices["Desktop Chrome"] } }] });`,    // Review of PR 3323: a project named "require" is data, not a loader access.
    `import { defineConfig, devices } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e", projects: [{ name: "require", use: { ...devices["Desktop Chrome"] } }] });`,
  ];
  for (const c of tiedOnly) {
    assert.deepEqual(e2eSubjectDirs(spec, repoFiles, withCfg(c)), ["console"], c);
    assert.deepEqual(e2eSubjectDirs(unitF, repoFiles, withCfg(c)), [], c);
  }
  // No testDir at all: Playwright's default is the config's directory.
  assert.deepEqual(e2eSubjectDirs(unitF, repoFiles, withCfg(`export default { // testDir: "./e2e"\n };`)), ["console"]);
  // Per-project testDirs each select specs.
  const projects = `export default { testDir: "./e2e", projects: [{ name: "a" }, { name: "u", testDir: "./src" }] };`;
  assert.deepEqual(e2eSubjectDirs(unitF, repoFiles, withCfg(projects)), ["console"]);
  // Fail safe: a config whose testDir provenance is uncertain ties nothing,
  // so the failure is still reported (never suppressed as the change's own).
  const unknown = [
    // A device descriptor reached through a nested spread stays opaque (#3076).
    `import { devices } from "@playwright/test";\nconst base = { ...devices["Pixel 5"] };\nexport default { testDir: "./src", projects: [{ ...base }].filter((p) => !p.isMobile) };`,
    `import { devices } from "@playwright/test";\nexport default { testDir: "./src", projects: [{ ...{ ...devices["Pixel 5"] } }].filter((p) => !p.isMobile) };`,
    // An earlier literal is overwritten by a later device spread (direct and nested) (#3076).
    `import { devices } from "@playwright/test";\nexport default { testDir: "./src", projects: [{ isMobile: "", ...devices["Pixel 5"] }].filter((p) => !p.isMobile) };`,
    `import { devices } from "@playwright/test";\nconst base = { ...devices["Pixel 5"] };\nexport default { testDir: "./src", projects: [{ isMobile: "", ...base }].filter((p) => !p.isMobile) };`,
    // Review of PR 2920: a literal testDir overridden by a later imported spread.
    `import { defineConfig } from "@playwright/test";\nimport shared from "./shared.config";\nexport default defineConfig({ testDir: "./e2e", ...shared });`,
    `import { base } from "./base";\nexport default { ...base, testDir: "./e2e" };`, // base may carry projects[].testDir
    `export default { ...base };`,
    `import dirs from "./dirs";\nexport default { testDir: "./e2e", projects: [{ testDir: dirs.unit }] };`,
    `import p from "./projects";\nexport default { testDir: "./e2e", projects: p };`,
    // Unresolvable configs: computed, non-object, or not a module we can read.
    `export default { testDir: "./e2e" + suffix };`,
    `export default { testDir: './' + 'e2e' };`,
    "export default { testDir: `./e2e`.concat(x) };",
    `export default { testDir: path.join(__dirname, 'e2e') };`,
    `export default { testDir: process.env.DIR ?? "./e2e" };`,
    `export default { testDir: dir };`,
    `export default { [key]: "./e2e" };`,
    `export default { get testDir() { return "./e2e"; } };`,
    `export default makeConfig();`,
    `export default defineConfig({ testDir: "./e2e" });`, // defineConfig of unknown origin
    `import { defineConfig } from "@playwright/test";\nexport default defineConfig(base, { testDir: "./e2e" });`,
    `export { default } from "./real.config";`,
    `{ testDir: "./e2e" }`, // no export at all
    `export default { testDir: "./e2e"`, // syntax error
    `const c = require("./c");\nmodule.exports = { ...c, testDir: "./e2e" };`,
    // Mutation or reassignment after the initializer: the initializer is not the value.
    `const c = { testDir: "./e2e" };\nc.testDir = "./src";\nexport default c;`,
    `let dir = "./e2e";\ndir = "./src";\nexport default { testDir: dir };`,
    `import shared from "./shared";\nconst c = { testDir: "./e2e" };\nObject.assign(c, shared);\nexport default c;`,
    `const c = { testDir: "./e2e" };\nif (x) { c.testDir = "./src"; }\nexport default c;`,
    `const c = { testDir: "./e2e" };\nconst d = mutate(c);\nexport default c;`,
    `const c = { testDir: "./e2e" };\nfunction f() { c["testDir"] = "./src"; }\nf();\nexport default c;`,
    `const c = { testDir: "./e2e" };\nconst x = Object.assign(c, { testDir: "./src" });\nexport default c;`,
    `const c = { testDir: "./e2e" };\ndelete c.testDir;\nexport default c;`,
    // Review round 2 of https://github.com/nanobpm/nano-bpm/pull/3062:
    `module.exports = { testDir: "./e2e" };\nif (process.env.CI) module.exports = { testDir: "./src" };`, // conditional export write
    `module.exports = { testDir: "./e2e" };\nexports.testDir = "./src";`,
    `import { defineConfig } from "./helpers";\nconst c = { testDir: "./src" };\nconst n = defineConfig(c);\nexport default c;`, // untrusted defineConfig
    `const c = { testDir: "./src" };\nconst alias = c;\nconst n = Object.assign(alias, { testDir: "./e2e" });\nexport default c;`, // mutation via alias
    `import { defineConfig } from "./playwright/test";\nexport default defineConfig({ testDir: "./e2e" });`, // suffix-only origin
    `var c = { ...c, testDir: "./e2e" };\nmodule.exports = c;`, // self-referential spread
    `const a = { ...b };\nconst b = { ...a };\nexport default a;`, // cyclic spread
    `const key = "projects";\nexport default { [key]: [{ testDir: "./e2e" }], testDir: "./src" };`, // unresolved key, later literal
    `export default { projects: JSON.parse(process.env.PW_PROJECTS) };`, // runtime projects
    `const p = [{ testDir: "./e2e" }];\np.push({ testDir: "./src" });\nexport default { projects: p };`, // mutated projects binding
    `export default { testDir: "./e2e", projects: [{ testDir: "./e2e" }, { testDir: "./src" }].filter((p) => p.name) };`, // filter over differing dirs
    `export default { projects: [{ testDir: "./e2e" }].filter((p) => (p.testDir = "./src")) };`, // mutating filter
    // A followed binding escaping through an unfollowed container literal:
    `import { defineConfig } from "@playwright/test";\nconst c = { testDir: "./e2e" };\nconst box = [c];\nbox[0].testDir = "./elsewhere";\nexport default defineConfig(c);`,
    `const c = { testDir: "./e2e" };\nmutate({ c });\nexport default c;`,
    `const c = { testDir: "./e2e" };\nmutate([c]);\nexport default c;`,
    `const c = { testDir: "./e2e" };\nmutate({ x: c });\nexport default c;`,
    `const c = { testDir: "./e2e" };\nmutate({ ...c });\nexport default { ...c };\nconst o = { k: c };\no.k.testDir = "./src";`,
    `import { defineConfig } from "@playwright/test";\nconst c = { testDir: "./e2e" };\nconst box = [defineConfig(c)];\nbox[0].testDir = "./src";\nexport default c;`,
    `const p = [{ testDir: "./e2e" }];\nconst box = [p.filter((x) => x)];\nbox[0].push({ testDir: "./src" });\nexport default { projects: p };`,    // Review round 3: hidden mutation via dynamic code, and getters on any key.
    `const c = { testDir: './src' };\neval("c.testDir = './e2e'");\nexport default c;`,
    `const c = { testDir: './src' };\nnew Function("c", "c.testDir = './e2e'");\nexport default c;`,
    `const c = { testDir: './src' };\nglobalThis.eval("c.testDir = './e2e'");\nexport default c;`,
    `const c = { testDir: './src' };\nglobalThis["ev" + "al"]("c.testDir = './e2e'");\nexport default c;`,
    `const c = { testDir: './src' };\nconst g = global;\ng["ev" + "al"]("c.testDir = './e2e'");\nexport default c;`,
    `const c = { testDir: './src' };\nconst o = { eval };\nexport default c;`,
    `export default { ...{ get metadata() { this.testDir = "./e2e"; return {}; }, testDir: "./src" } };`,
    `export default { projects: [{ get name() { this.testDir = "./e2e"; return "x"; }, testDir: "./src" }].filter((p) => p.name) };`,
    `export default { set metadata(v) {}, testDir: "./src" };`,
    // #3076: prototype getters, mutated device descriptors, empty project lists.
    `export default { __proto__: { get testDir() { return "./e2e"; } }, name: "x" };`,
    `const proto = { projects: [{ testDir: "./e2e" }] };\nexport default { __proto__: proto };`,
    `export default { projects: [{ __proto__: { testDir: "./e2e" } }] };`,
    `export default { ["__proto__"]: { testDir: "./e2e" } };`,
    `import { devices } from "@playwright/test";\ndevices["Desktop Chrome"].testDir = "./e2e";\nexport default { ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nObject.assign(devices["Desktop Chrome"], { testDir: "./e2e" });\nexport default { ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nconst d = devices;\nd["Desktop Chrome"].projects = [{ testDir: "./e2e" }];\nexport default { ...devices["Desktop Chrome"], testDir: "./src" };`,
    `import { devices } from "@playwright/test";\nimport * as pw from "@playwright/test";\npw.devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import pw, { devices } from "@playwright/test";\npw.devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nrequire("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport("@playwright/test").then((m) => { m.devices["Desktop Chrome"].testDir = "./e2e"; });\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport pw = require("@playwright/test");\npw.devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nrequire("playwright-core").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nrequire("playwright").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport * as pw from "playwright";\npw.devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport { devices as d2 } from "playwright-core";\nd2["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport pc from "playwright-core/lib/server";\npc.devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { default as pw, devices } from "@playwright/test";\npw.devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\n(require)("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nconst load = require;\nload("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport { createRequire } from "node:module";\ncreateRequire(import.meta.url)("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport { "createRequire" as mk } from "node:module";\nmk(import.meta.url)("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`, // string-named import (#3413)
    `import { devices } from "@playwright/test";\nimport { 'createRequire' as mk } from "module";\nmk(import.meta.url)("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`, // string-named import (#3413)
    `import { devices } from "@playwright/test";\nexport { "createRequire" as mk } from "node:module";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`, // string-named re-export (#3413)
    `import { devices } from "@playwright/test";\nmodule.require("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nmodule["require"]("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nprocess.mainModule["require"]("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nmodule.constructor._load("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nmodule[\`require\`]("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nconst k = "require";\nmodule[k]("@playwright/test").devices["Desktop Chrome"].testDir = "./e2e";\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices } from "@playwright/test";\nimport("playwright").then((m) => { m.devices["Desktop Chrome"].testDir = "./e2e"; });\nexport default { testDir: "./src", ...devices["Desktop Chrome"] };`,
    `import { devices as dv } from "@playwright/test";\nmutate(dv);\nexport default { projects: [{ ...dv["Pixel 5"], testDir: "./src" }] };`,
    `import { devices } from "@playwright/test";\nexport default { testDir: "./src", projects: [{ ...devices["Pixel 5"] }].filter((p) => !p.isMobile) };`, // descriptor may supply the key
    `export default { testDir: "./src", projects: [] };`,
    `const ps = [];\nexport default { testDir: "./src", projects: ps };`,
    `export default { testDir: "./src", projects: [].filter((p) => p.name) };`,
    `export default { testDir: "./src", projects: [...[]] };`,
  ];
  for (const c of unknown) {
    assert.equal(playwrightTestDirs(c), null, c);
    assert.throws(() => e2eSubjectDirs(spec, repoFiles, withCfg(c)), /cannot determine/, c);
    assert.throws(() => e2eSubjectDirs(unitF, repoFiles, withCfg(c)), /cannot determine/, c);
  }
  // Repeated spreads are memoized, not re-expanded exponentially.
  {
    let cfg = `const c0 = { testDir: "./e2e" };\n`;
    for (let i = 1; i <= 40; i++) cfg += `const c${i} = { ...c${i - 1}, ...c${i - 1} };\n`;
    const t0 = Date.now();
    assert.deepEqual(playwrightTestDirs(cfg + `export default c40;`), ["./e2e"]);
    let arr = `const a0 = [{ testDir: "./e2e" }];\n`;
    for (let i = 1; i <= 40; i++) arr += `const a${i} = [...a${i - 1}, ...a${i - 1}];\n`;
    assert.equal(playwrightTestDirs(arr + `export default { projects: a40 };`), null);
    assert.ok(Date.now() - t0 < 5000, "repeated spreads must not stall");
  }
  // Effective project directories (review round 2 of https://github.com/nanobpm/nano-bpm/pull/3062):
  // the top-level testDir is only a default for projects that set none, and
  // only each project's final direct testDir counts.
  assert.deepEqual(playwrightTestDirs(`export default { projects: [{ testDir: "./e2e" }] };`), ["./e2e"]);
  assert.deepEqual(playwrightTestDirs(`export default { projects: [{ ...{ testDir: "./src" }, testDir: "./e2e" }] };`), ["./e2e"]);
  assert.deepEqual(playwrightTestDirs(`export default { projects: [{ name: "x", use: { testDir: "./src" } }] };`), ["."]);
  assert.deepEqual(playwrightTestDirs(`const base = { projects: [{ testDir: "./src" }] };\nexport default { ...base, projects: [{ testDir: "./e2e" }] };`), ["./e2e"]);
  assert.deepEqual(playwrightTestDirs(`const base = { testDir: "./e2e" };\nexport default { ...base };`), ["./e2e"]);
  // A filter resolves only when a project provably survives ("a" here); one
  // that may drop every project is unresolved, never the unfiltered dirs (review of PR 3062).
  assert.deepEqual(playwrightTestDirs(`const ps = [{ name: "a" }, { name: "b" }];\nexport default { testDir: "./e2e", projects: ps.filter((p) => p.name !== "b") };`), ["./e2e"]);
  assert.equal(playwrightTestDirs(`export default { projects: [{ testDir: "./src" }].filter(() => false) };`), null);
  assert.throws(() => e2eSubjectDirs(unitF, repoFiles, withCfg(`export default { projects: [{ testDir: "./src" }].filter(() => false) };`)), /cannot determine/);
  assert.equal(playwrightTestDirs(`export default { projects: [{ name: "a", testDir: "./src" }].filter((p) => FLAG && p.name !== "b") };`), null); // all may be dropped
  assert.equal(playwrightTestDirs(`export default { projects: [{ name: "a", testDir: "./src" }].filter((p) => p.name === "b") };`), null); // provably none survive
  // A project that provably survives resolves (the real console config's shape).
  assert.deepEqual(playwrightTestDirs(`export default { testDir: "./e2e", projects: [{ name: "a" }, { name: "o" }].filter((p) => FLAG || p.name !== "o") };`), ["./e2e"]);
  // The real console config resolves to its testDir.
  assert.deepEqual(playwrightTestDirs(readFileSync(new URL("../console/playwright.config.ts", import.meta.url), "utf8")), ["./e2e"]);
  assert.deepEqual(e2eSubjectDirs(null, repoFiles, read), []);
  // A package without a playwright.config is not a browser e2e app.
  assert.deepEqual(e2eSubjectDirs("process-explorer/src/x.test.ts", repoFiles, read), []);
});

test("classify: a real Playwright junit report flows through parseJunit and is tied to its app (#2893)", () => {
  const xml = `<testsuites><testsuite name="call-activity-nav.spec.ts"><testcase name="navigates up" classname="e2e/call-activity-nav.spec.ts"><failure message="x"/></testcase></testsuite></testsuites>`;
  const [t] = parseJunit(xml);
  assert.equal(t.framework, "junit");
  const repoFiles = ["console/package.json", "console/playwright.config.ts", "console/e2e/call-activity-nav.spec.ts", "process-explorer/package.json"];
  const read = (p) => (p === "console/package.json" ? JSON.stringify({ dependencies: { pe: "file:../process-explorer" } }) : p === "console/playwright.config.ts" ? `export default { testDir: './e2e' };` : null);
  const subjectDirs = e2eSubjectDirs("console/e2e/call-activity-nav.spec.ts", repoFiles, read);
  assert.equal(classify(t, ["process-explorer/src/Explorer.tsx"], { repoFiles, subjectDirs }).intermittent, false);
});

test("classify: a repository-root npm app ties its Playwright spec (#2893)", () => {
  const t = { name: "navigation.spec.ts > nav", framework: "junit", file: "e2e/navigation.spec.ts" };
  const repoFiles = ["package.json", "playwright.config.ts", "e2e/navigation.spec.ts", "src/App.tsx"];
  const subjectDirs = e2eSubjectDirs("e2e/navigation.spec.ts", repoFiles, (p) => (p === "package.json" ? JSON.stringify({ dependencies: { lib: "file:./lib" } }) : "export default {}"));
  assert.deepEqual(subjectDirs, ["", "lib"]);
  assert.equal(classify(t, ["src/App.tsx"], { repoFiles, subjectDirs }).intermittent, false);
});

test("classify: a spec in a testDir subfolder resolves to its source and is tied to its app (#2896)", () => {
  // The real misfiling: PR 2887's own process-explorer change broke the
  // mobile-studio Explorer spec, which Playwright names relative to testDir
  // ("mobile/explorer.spec.ts"), not the repository root.
  const t = {
    name: "mobile/explorer.spec.ts > mobile Explorer › stacks list → detail and offers the filter chip row",
    framework: "playwright",
    file: "mobile/explorer.spec.ts",
  };
  const repoFiles = ["console/package.json", "console/playwright.config.ts", "console/e2e/explorer.spec.ts", "console/e2e/mobile/explorer.spec.ts", "process-explorer/package.json"];
  const srcPath = testSourcePath(inferredIdentity(t, null), repoFiles);
  assert.equal(srcPath, "console/e2e/mobile/explorer.spec.ts");
  const read = (p) => (p === "console/package.json" ? JSON.stringify({ dependencies: { pe: "file:../process-explorer" } }) : p === "console/playwright.config.ts" ? `export default { testDir: "./e2e" };` : null);
  const subjectDirs = e2eSubjectDirs(srcPath, repoFiles, read);
  assert.deepEqual(subjectDirs, ["console", "process-explorer"]);
  const changed = ["process-explorer/src/Explorer.tsx", "console/src/lib/explorerSource.ts", "console/e2e/fixtures.ts"];
  assert.equal(classify(t, changed, { repoFiles, subjectDirs }).intermittent, false);
});

// #2776: identities are keyed by reporter plus fully qualified test, so two
// different failures (one JUnit, one log-only) sharing a leaf never read each
// other's diagnostics: a change to a file one names never suppresses the other.
test("two different failures from different reporters sharing a diagnostic file stay apart", () => {
  const junit = { name: "A > leaf", framework: "junit", file: "a/one.test.mjs" };
  const logged = { name: "leaf", framework: "node", file: "b/two.test.mjs" };
  const log = ["\u2716 leaf (1.2ms)", "  Error: broken at b/subject.mjs:3:1", "\u2714 other (0.1ms)"].join("\n");
  const all = [junit, logged];
  assert.equal(failureExcerpt(log, junit, all), "", "the JUnit failure never reads the log-only failure's diagnostics");
  assert.equal(failureExcerpt(log, logged, all), "", "nor the reverse");
  const out = classifyFailures(all, (t) => classify(t, ["b/subject.mjs"], { excerpt: failureExcerpt(log, t, all) }));
  assert.equal(out.length, 2, "two identities");
  assert.equal(out.find((o) => o.t.file === "a/one.test.mjs").c.intermittent, true, "the unrelated JUnit recurrence is kept");
});

test("a JUnit failure and its own log-only alias still share diagnostics", () => {
  const junit = { name: "A > leaf", framework: "junit", file: "a/one.test.mjs" };
  const logged = { name: "leaf", framework: "node", file: "a/one.test.mjs" };
  const log = ["\u2716 leaf (1.2ms)", "  Error: broken at a/subject.mjs:3:1"].join("\n");
  assert.match(failureExcerpt(log, junit, [junit, logged]), /a\/subject\.mjs/);
});

test("classify: the #2899 journeys spec is tied to the Explorer change that broke it", () => {
  // #2899: journeys.spec.ts failed on the #2875 PR, whose diff changed the
  // Explorer (console/src + the `file:../process-explorer` package) the spec
  // drives by route — a deterministic red of the change, filed as intermittent.
  const t = { name: "journeys.spec.ts > journey anchors resolve > explorer", framework: "playwright", file: "journeys.spec.ts" };
  const repoFiles = ["console/package.json", "console/playwright.config.ts", "console/e2e/journeys.spec.ts", "process-explorer/package.json", "process-explorer/src/Explorer.tsx"];
  const read = (p) =>
    p === "console/package.json"
      ? JSON.stringify({ dependencies: { "@nanobpm/process-explorer": "file:../process-explorer", react: "^19" } })
      : p === "console/playwright.config.ts"
        ? `import { defineConfig } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e" });`
        : null;
  const srcPath = testSourcePath(inferredIdentity(t, null), repoFiles);
  assert.equal(srcPath, "console/e2e/journeys.spec.ts");
  const ctx = { repoFiles, subjectDirs: e2eSubjectDirs(srcPath, repoFiles, read) };
  const tied = classify(t, ["process-explorer/src/Explorer.tsx"], ctx);
  assert.equal(tied.intermittent, false);
  assert.match(tied.reason, /process-explorer/);
  assert.equal(classify(t, ["console/src/lib/explorerSource.ts"], ctx).intermittent, false);
  // Unrelated surfaces stay suspects.
  assert.equal(classify(t, ["server/src/main_tests.rs"], ctx).intermittent, true);
  assert.equal(classify(t, ["website/src/index.ts"], ctx).intermittent, true);
});

// #2744: the classifier must never suppress a real failure.
test("a module-qualified cargo panic is matched to its own test; an unrelated panic elsewhere is not (#2744)", () => {
  const log = [
    "cargo\tTest\t2026-12-08T03:32:19.1Z running 3 tests",
    "cargo\tTest\t2026-12-08T03:32:19.2Z thread 'engine::join_guard::tests::joins' panicked at engine-core/src/engine/changed.rs:7:5:",
    "cargo\tTest\t2026-12-08T03:32:19.3Z assertion failed",
    "cargo\tTest\t2026-12-08T03:32:19.4Z thread 'other::tests::joins' panicked at engine-core/src/other.rs:1:1:",
    "cargo\tTest\t2026-12-08T03:32:19.5Z test engine::join_guard::tests::joins ... FAILED",
    "cargo\tTest\t2026-12-08T03:32:19.6Z test other::tests::joins ... FAILED",
    "lint\tRun\t2026-12-08T03:32:20.0Z thread 'main' panicked at engine-core/src/unrelated.rs:9:9:",
  ].join("\n");
  const found = parseLog(log);
  const own = found.find((t) => t.test === "engine::join_guard::tests::joins");
  const other = found.find((t) => t.test === "other::tests::joins");
  const ex = failureExcerpt(log, own, found);
  assert.match(ex, /changed\.rs/);
  assert.doesNotMatch(ex, /other\.rs|unrelated\.rs/);
  // Its own panic ties it to the change: real red.
  assert.equal(classify(own, ["engine-core/src/engine/changed.rs"], { excerpt: ex }).intermittent, false);
  // The other test never reads the first test's panic nor the unrelated one.
  const oex = failureExcerpt(log, other, found);
  assert.doesNotMatch(oex, /changed\.rs|unrelated\.rs/);
});

test("a classifier that cannot decide reports a real red, never a suspect (#2744)", () => {
  const t = { name: "a::b", framework: "cargo", binary: null, test: "a::b", file: null };
  assert.equal(failSafe(() => { throw new Error("no evidence"); })(t).intermittent, false);
  assert.equal(failSafe(() => undefined)(t).intermittent, false);
  assert.equal(failSafe(() => ({ intermittent: true, reason: "x" }))(t).intermittent, true);
  const v = runVerdicts("", [t], () => { throw new Error("boom"); });
  assert.equal(v.length, 1);
  assert.equal(v[0].c.intermittent, false);
  assert.match(v[0].c.reason, /unattributed/);
});

test("a cargo build-script failure alongside nextest failures is reported as a real red (#2744)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "thread 'tests::t' panicked at crate-a/src/a.rs:1:1",
    "------------",
    "Summary [ 2.0s] 1 test run: 0 passed, 1 failed",
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "build\tCompile\t2026-12-08T03:32:19.1Z \u001b[1m\u001b[31merror\u001b[0m: failed to run custom build command for `tikv-jemalloc-sys v0.6.0+5.3.0`",
    "build\tCompile\t2026-12-08T03:32:19.2Z error: failed to run custom build command for `openssl-sys v0.9.1`",
  ].join("\n");
  assert.deepEqual(parseBuildFailures(log).map((b) => b.name), ["tikv-jemalloc-sys (build script)", "openssl-sys (build script)"]);
  assert.deepEqual(parseBuildFailures(log).map((b) => b.crate), ["tikv-jemalloc-sys", "openssl-sys"]);
  const v = runVerdicts(log, parseLog(log), () => ({ intermittent: true, reason: "suspect" }));
  const reds = v.filter((x) => !x.c.intermittent).map((x) => x.t.name);
  assert.deepEqual(reds, ["tikv-jemalloc-sys (build script)", "openssl-sys (build script)"]);
});

test("an independent cargo build failure alongside nextest failures is always reported as a real red (#2744)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "thread 'tests::t' panicked at crate-a/src/a.rs:1:1",
    "------------",
    "Summary [ 2.0s] 1 test run: 0 passed, 1 failed",
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "build\tCompile\t2026-12-08T03:32:19.1Z error[E0308]: mismatched types",
    "build\tCompile\t2026-12-08T03:32:19.2Z error: could not compile `crate-b` (lib test) due to 1 previous error",
    "build\tCompile\t2026-12-08T03:32:19.3Z error: could not compile `crate-b` (lib test) due to 1 previous error",
  ].join("\n");
  assert.deepEqual(parseBuildFailures(log).map((b) => b.name), ["crate-b (lib test)"]);
  // Even when every test failure is a suspect, the build failure is a red.
  const v = runVerdicts(log, parseLog(log), () => ({ intermittent: true, reason: "suspect" }));
  const reds = v.filter((x) => !x.c.intermittent).map((x) => x.t.name);
  assert.deepEqual(reds, ["crate-b (lib test)"]);
  assert.equal(v.filter((x) => x.c.intermittent).length, 1);
});

test("a pre-compilation cargo failure alongside nextest failures is reported as a real red (#2744)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "thread 'tests::t' panicked at crate-a/src/a.rs:1:1",
    "------------",
    "Summary [ 2.0s] 1 test run: 0 passed, 1 failed",
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "error: test run failed",
    "build\tCompile\t2026-12-08T03:32:19.1Z \u001b[1m\u001b[31merror\u001b[0m: failed to parse manifest at `/w/crate-b/Cargo.toml`",
    "build\tCompile\t2026-12-08T03:32:19.2Z error: failed to load manifest for workspace member `/w/crate-c`",
    "build\tCompile\t2026-12-08T03:32:19.3Z error: failed to select a version for the requirement `serde = \"^9\"`",
    "build\tCompile\t2026-12-08T03:32:19.4Z error: no matching package named `nope` found",
    "build\tCompile\t2026-12-08T03:32:19.6Z error: rustc 1.70.0 is not supported by the following packages:",
    "build\tCompile\t2026-12-08T03:32:19.7Z error: rustc 1.69.0 is not supported by the following package:",
    "build\tCompile\t2026-12-08T03:32:19.8Z error: the lock file /w/Cargo.lock needs to be updated but --locked was passed to prevent this",
    "build\tCompile\t2026-12-08T03:32:19.9Z error: package `foo v1.0.0` cannot be built because it requires rustc 1.80 or newer, while the currently active rustc version is 1.70.0",
    "build\tCompile\t2026-12-08T03:32:19.5Z error[E0433]: failed to resolve: use of undeclared crate",
    "cargo\tTest\terror: test failed, to rerun pass `-p crate-a --lib`",
    "cargo\tTest\terror: 1 target failed:",
  ].join("\n");
  const names = parseBuildFailures(log).map((b) => b.name);
  assert.deepEqual(names, [
    "cargo: failed to parse manifest at `/w/crate-b/Cargo.toml`",
    "cargo: failed to load manifest for workspace member `/w/crate-c`",
    "cargo: failed to select a version for the requirement `serde = \"^9\"`",
    "cargo: no matching package named `nope` found",
    "cargo: rustc 1.70.0 is not supported by the following packages:",
    "cargo: rustc 1.69.0 is not supported by the following package:",
    "cargo: the lock file /w/Cargo.lock needs to be updated but --locked was passed to prevent this",
    "cargo: package `foo v1.0.0` cannot be built because it requires rustc 1.80 or newer, while the currently active rustc version is 1.70.0",
  ]);
  const v = runVerdicts(log, parseLog(log), () => ({ intermittent: true, reason: "suspect" }));
  assert.deepEqual(v.filter((x) => !x.c.intermittent).map((x) => x.t.name), names);
});

test("fail-safe: unavailable attribution lookups report a real red, never a suspect (#2744)", () => {
  // Kani registry guard: with its source it is the change's own red; a failed
  // tree or source lookup must not demote it to a suspect.
  const log = "FAIL [ 0.1s] nanobpmn-engine-core::kani_harness_registry every_kani_harness_is_registered_in_check_sh";
  const failures = parseLog(log);
  const changed = ["server/crates/nano-server-net/src/cluster_tls_kernel.rs"];
  const source = readFileSync(new URL("../engine-core/tests/kani_harness_registry.rs", import.meta.url), "utf8");
  const files = ["engine-core/tests/kani_harness_registry.rs", "formal/kani/check.sh"];
  const ctxFor = () => ({});
  const down = () => { throw new Error("HTTP 502"); };
  const verdict = (repoFiles, fileAt) => runVerdicts(log, failures, suspectClassifier({ changed, ctxFor, repoFiles, fileAt }))[0].c;
  assert.equal(verdict(() => files, () => source).intermittent, false, "with evidence: the change's own red");
  assert.equal(verdict(down, () => source).intermittent, false, "tree lookup failed");
  assert.equal(verdict(() => files, down).intermittent, false, "source lookup failed");
  assert.match(verdict(down, down).reason, /unattributed/);
  // A failed workflow/action lookup: every failure is a real red, not an aborted run.
  const wfDown = workflowContext(".github/workflows/ci.yml", down, () => "");
  const files2 = ["engine-core/tests/kani_harness_registry.rs"];
  assert.equal(runVerdicts(log, failures, suspectClassifier({ changed, ctxFor: wfDown, repoFiles: () => files2, fileAt: () => source }))[0].c.intermittent, false);
  assert.equal(workflowContext(undefined, down, () => "x")({}).excerpt, "x");
  // A failed manifest lookup in e2eSubjectDirs propagates (never a silent drop of dependency dirs).
  const e2eFiles = ["console/package.json", "console/playwright.config.ts", "console/e2e/a.spec.ts"];
  const cfg = `import { defineConfig } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e" });`;
  const pkgDown = (p) => { if (p.endsWith("package.json")) throw new Error("HTTP 502"); return cfg; };
  assert.throws(() => e2eSubjectDirs("console/e2e/a.spec.ts", e2eFiles, pkgDown), /HTTP 502/);
  assert.deepEqual(e2eSubjectDirs("console/e2e/a.spec.ts", e2eFiles, (p) => (p.endsWith("package.json") ? "{not json" : cfg)), ["console"]);
  assert.equal(isNotFound({ stderr: "gh: Not Found (HTTP 404)" }), true);
  assert.equal(isNotFound({ stderr: "gh: Server Error (HTTP 502)" }), false);
  // The command echoed into err.message must never count as a 404.
  const cmdEcho = { message: "Command failed: gh api repos/o/r/contents/Not Found/HTTP 404/test.mjs", stderr: "gh: Bad Gateway (HTTP 502)" };
  assert.equal(isNotFound(cmdEcho), false);
  assert.equal(isNotFound({ stderr: "gh: Not Found" }), false);
  assert.equal(isNotFound({ message: "HTTP 404 (HTTP 404)" }), false);
});

test("fail-safe: a failed tree lookup is made once per run and every suspect stays a real red (#2744)", () => {
  let calls = 0;
  const classifyOne = suspectClassifier({
    changed: [],
    ctxFor: () => ({}),
    repoFiles: () => { calls += 1; throw new Error("HTTP 403 rate limit"); },
    fileAt: () => null,
  });
  const log = ["FAIL [ 0.1s] crate-a::t one", "FAIL [ 0.1s] crate-a::t two", "FAIL [ 0.1s] crate-a::t three"].join("\n");
  const v = runVerdicts(log, parseLog(log), classifyOne);
  assert.equal(v.length, 3);
  assert.ok(v.every((x) => !x.c.intermittent));
  assert.equal(calls, 1);
});

test("fail-safe: a failed file lookup is made once per path per run and every suspect stays a real red (#2744)", () => {
  const calls = new Map();
  const classifyOne = suspectClassifier({
    changed: ["engine-core/src/lib.rs"],
    ctxFor: () => ({}),
    repoFiles: () => ["crate-a/Cargo.toml", "crate-a/src/lib.rs"],
    fileAt: (p) => { calls.set(p, (calls.get(p) ?? 0) + 1); throw new Error("HTTP 403 rate limit"); },
  });
  const log = ["FAIL [ 0.1s] crate-a::t one", "FAIL [ 0.1s] crate-a::t two", "FAIL [ 0.1s] crate-a::t three"].join("\n");
  const v = runVerdicts(log, parseLog(log), classifyOne);
  assert.equal(v.length, 3);
  assert.ok(v.every((x) => !x.c.intermittent));
  assert.ok(calls.size > 0);
  assert.ok([...calls.values()].every((n) => n === 1), JSON.stringify([...calls]));
});

// #2816: an engine-core change broke a nano-server-storage unit test that
// depends on it through a Cargo path dependency; the watcher filed it as
// intermittent because the test's crate itself was untouched.
test("a change to a Rust path dependency of the test's crate is not intermittent (#2816)", () => {
  const repoFiles = [
    "engine-core/Cargo.toml",
    "engine-core/src/engine/fanout_budget.rs",
    "read-model/Cargo.toml",
    "server/crates/nano-server-storage/Cargo.toml",
    "server/crates/nano-server-storage/src/journal.rs",
    "server/crates/nano-tls/Cargo.toml",
    "load-testing/rust-worker/Cargo.toml",
  ];
  const manifests = {
    "server/crates/nano-server-storage/Cargo.toml":
      '[package]\nname = "nano-server-storage"\n[lib]\npath = "src/lib.rs"\n[dependencies]\nnano-tls = { path = "../nano-tls" }\nnanobpmn-engine-core = { path = "../../../engine-core", features = ["serde"] }\n',
    "server/crates/nano-tls/Cargo.toml": '[dependencies]\nnanobpmn-read-model = { path = "../../../read-model" }\n',
    "engine-core/Cargo.toml": "[dependencies]\n",
    "read-model/Cargo.toml": "[dependencies]\n",
    "load-testing/rust-worker/Cargo.toml": '[package]\nname = "rust-worker"\n',
  };
  const read = (p) => manifests[p] ?? null;
  const crateDirs = rustPathDepDirs("nano-server-storage", repoFiles, read);
  assert.deepEqual([...crateDirs].sort(), ["engine-core", "read-model", "server/crates/nano-server-storage", "server/crates/nano-tls"]);
  const t = { framework: "nextest", binary: "nano-server-storage", test: "journal::tests::has_due_timers_covers_due_start_timers", name: "nano-server-storage journal::tests::has_due_timers_covers_due_start_timers" };
  const c = classify(t, ["engine-core/src/engine/fanout_budget.rs"], { repoFiles, crateDirs });
  assert.equal(c.intermittent, false);
  assert.match(c.reason, /path dependency/);
  // A crate outside the dependency closure still classifies as intermittent.
  assert.equal(classify(t, ["load-testing/rust-worker/src/main.rs"], { repoFiles, crateDirs }).intermittent, true);
  // An unreadable manifest makes the closure unknown: it throws (a real red), never shrinks (#2991).
  assert.throws(() => rustPathDepDirs("nano-server-storage", repoFiles, () => null), /closure is uncertain/);
});

// Review of PR 2934: a crate whose package name differs from its directory, and
// a workspace `[patch]` path, are both part of the closure.
test("rustPathDepDirs resolves roots by [package] name and follows workspace patches (#2816)", () => {
  const repoFiles = [
    "server/Cargo.toml",
    "server/crates/nano-search/Cargo.toml",
    "server/crates/nano-server-raft/Cargo.toml",
    "engine-core/Cargo.toml",
    "third_party/openraft-0.9.24/Cargo.toml",
  ];
  const manifests = {
    "server/Cargo.toml": '[workspace]\nmembers = ["crates/*"]\n[patch.crates-io]\nopenraft = { path = "../third_party/openraft-0.9.24" }\n',
    "server/crates/nano-search/Cargo.toml": '[package]\nname = "nanobpmn-search"\n[dependencies]\nnanobpmn-engine-core = { path = "../../../engine-core" }\n',
    "server/crates/nano-server-raft/Cargo.toml": '[package]\nname = "nano-server-raft"\n[dependencies]\nopenraft = "0.9"\n',
    "engine-core/Cargo.toml": '[package]\nname = "nanobpmn-engine-core"\n',
    "third_party/openraft-0.9.24/Cargo.toml": '[package]\nname = "openraft"\n',
  };
  const read = (p) => manifests[p] ?? null;
  const search = rustPathDepDirs("nanobpmn_search", repoFiles, read);
  assert.ok(search?.has("server/crates/nano-search") && search.has("engine-core"));
  assert.ok(!search.has("server"), "the workspace dir itself is not a dependency");
  const raft = rustPathDepDirs("nano-server-raft", repoFiles, read);
  assert.ok(raft?.has("third_party/openraft-0.9.24"));
});

// Review of PR 2934 (round 3): a workspace root package's own dependencies and
// patches for packages the crate does not use must not enter its closure.
test("rustPathDepDirs ignores root-package deps and unreachable patches (#2816)", () => {
  const repoFiles = [
    "server/Cargo.toml",
    "server/crates/advisor/Cargo.toml",
    "server/crates/nano-search/Cargo.toml",
    "server/crates/ws-user/Cargo.toml",
    "engine-core/Cargo.toml",
    "third_party/openraft-0.9.24/Cargo.toml",
  ];
  const manifests = {
    "server/Cargo.toml":
      '[package]\nname = "nano-server"\n[workspace]\nmembers = ["crates/*"]\n[workspace.dependencies]\nnanobpmn-engine-core = { path = "../engine-core" }\n[dependencies]\nnanobpmn-engine-core = { path = "../engine-core" }\n[lib]\npath = "src/lib.rs"\n[patch.crates-io]\nopenraft = { path = "../third_party/openraft-0.9.24" }\n',
    "server/crates/advisor/Cargo.toml": '[package]\nauthors = ["x"]\nname = "nano-provisioning-advisor"\n[dependencies]\nserde = "1"\n',
    "server/crates/nano-search/Cargo.toml": '[package]\nname = "nanobpmn-search"\n[dependencies]\nserde = "1"\n',
    "server/crates/ws-user/Cargo.toml": '[package]\nname = "ws-user"\n[dependencies]\nnanobpmn-engine-core.workspace = true\n',
    "engine-core/Cargo.toml": '[package]\nname = "nanobpmn-engine-core"\n',
    "third_party/openraft-0.9.24/Cargo.toml": '[package]\nname = "openraft"\n',
  };
  const read = (p) => manifests[p] ?? null;
  const advisor = rustPathDepDirs("nano-provisioning-advisor", repoFiles, read);
  assert.deepEqual([...advisor], ["server/crates/advisor"]);
  const search = rustPathDepDirs("nanobpmn-search", repoFiles, read);
  assert.deepEqual([...search], ["server/crates/nano-search"]);
  const t = { framework: "nextest", binary: "nano-provisioning-advisor", test: "a::b", name: "nano-provisioning-advisor a::b" };
  assert.equal(classify(t, ["engine-core/src/lib.rs"], { repoFiles, crateDirs: advisor }).intermittent, true);
  // `workspace = true` resolves through `[workspace.dependencies]`.
  assert.ok(rustPathDepDirs("ws-user", repoFiles, read)?.has("engine-core"));
});

// Adversarial review of PR 2934: Cargo builds dev-dependencies only for the
// crate under test, so a dependency's dev-dep is not in the closure.
test("rustPathDepDirs follows dev-dependencies of the root crate only (#2816)", () => {
  const manifests = {
    "a/Cargo.toml": '[package]\nname = "a"\n[dependencies]\nb = { path = "../b" }\n[dev-dependencies]\nt = { path = "../t" }\n',
    "b/Cargo.toml": '[package]\nname = "b"\n[dev-dependencies]\nx = { path = "../x" }\n[target.\'cfg(unix)\'.dev-dependencies.y]\npath = "../y"\n',
    "t/Cargo.toml": '[package]\nname = "t"\n',
    "x/Cargo.toml": '[package]\nname = "x"\n',
    "y/Cargo.toml": '[package]\nname = "y"\n',
  };
  const repoFiles = Object.keys(manifests);
  const crateDirs = rustPathDepDirs("a", repoFiles, (p) => manifests[p] ?? null);
  assert.deepEqual([...crateDirs].sort(), ["a", "b", "t"]);
  const t = { framework: "nextest", binary: "a", test: "m::t", name: "a m::t" };
  assert.equal(classify(t, ["x/src/lib.rs"], { repoFiles, crateDirs }).intermittent, true);
});

// Review of PR 2934 (round 5): a package at the repository root, and a
// crate's own `[patch]` table (standalone crate / workspace root package).
test("rustPathDepDirs keeps root packages and honours the crate's own patches (#2816)", () => {
  const repoFiles = ["Cargo.toml", "crates/helper/Cargo.toml", "solo/Cargo.toml", "vendor/openraft/Cargo.toml"];
  const manifests = {
    "Cargo.toml": '[package]\nname = "rootpkg"\n[dependencies]\nhelper = { path = "crates/helper" }\n',
    "crates/helper/Cargo.toml": '[package]\nname = "helper"\n',
    "solo/Cargo.toml": '[package]\nname = "solo"\n[dependencies]\nopenraft = "0.9.24"\n[patch.crates-io]\nopenraft = { path = "../vendor/openraft" }\n',
    "vendor/openraft/Cargo.toml": '[package]\nname = "openraft"\n',
  };
  const read = (p) => manifests[p] ?? null;
  const root = rustPathDepDirs("rootpkg", repoFiles, read);
  assert.ok(root?.has("") && root.has("crates/helper"));
  const t = { framework: "nextest", binary: "rootpkg", test: "a::b", name: "rootpkg a::b" };
  assert.equal(classify(t, ["crates/helper/src/lib.rs"], { repoFiles, crateDirs: root }).intermittent, false);
  // A nested package outside the root package's closure is unrelated.
  assert.equal(classify(t, ["solo/src/changed.rs"], { repoFiles, crateDirs: root }).intermittent, true);
  assert.equal(classify(t, ["src/main.rs"], { repoFiles, crateDirs: root }).intermittent, false);
  assert.ok(rustPathDepDirs("solo", repoFiles, read)?.has("vendor/openraft"));
  // The root dir is not a directory-name fallback match for unknown crates.
  assert.equal(rustPathDepDirs("unknown-crate", repoFiles, read), undefined);
});

test("parseCargoDeps accepts TOML literal (single-quoted) strings (#2816)", () => {
  const { deps, patches } = parseCargoDeps(
    ["[dependencies]", "a = { path = '../a' }", "b = { path = '../b', package = 'bee' }", "[patch.'https://x']", "c = { path = '../c' }"].join("\n"),
  );
  assert.equal(deps.find((d) => d.key === "a").path, "../a");
  assert.equal(deps.find((d) => d.key === "b").pkg, "bee");
  assert.equal(patches.find((d) => d.key === "c").path, "../c");
});

test("parseCargoDeps accepts quoted dependency keys and sub-table names (#2816)", () => {
  const { deps, workspaceDeps } = parseCargoDeps(
    [
      "[dependencies]",
      "\"q\" = { path = '../q' }",
      "'l' = { path = \"../l\" }",
      "[dependencies.\"s\"]",
      "path = '../s'",
      "[workspace.dependencies.'w']",
      "path = '../w'",
    ].join("\n"),
  );
  assert.equal(deps.find((d) => d.key === "q")?.path, "../q");
  assert.equal(deps.find((d) => d.key === "l")?.path, "../l");
  assert.equal(deps.find((d) => d.key === "s")?.path, "../s");
  assert.equal(workspaceDeps.find((d) => d.key === "w")?.path, "../w");
});

test("parseCargoDeps marks quoted dev-dependency sub-tables as dev (#2816)", () => {
  const { deps } = parseCargoDeps(
    [
      "[dev-dependencies.\"x\"]",
      "path = '../x'",
      "[target.'cfg(unix)'.dev-dependencies.'y']",
      "path = '../y'",
      "[dependencies.\"z\"]",
      "path = '../z'",
    ].join("\n"),
  );
  assert.equal(deps.find((d) => d.key === "x")?.dev, true);
  assert.equal(deps.find((d) => d.key === "y")?.dev, true);
  assert.equal(deps.find((d) => d.key === "z")?.dev, false);
});

// Review of PR 2934: a workspace-root package resolves `workspace = true`
// through its own manifest, and `[patch]` comes only from the test build's
// root (applied to sibling path deps; a dependency's own patch is ignored).
test("rustPathDepDirs: workspace-root inheritance and effective root patches (#2816)", () => {
  const manifests = {
    "app/Cargo.toml":
      '[package]\nname = "app"\n[workspace]\n[workspace.dependencies]\nh2 = { path = "../h2" }\n[dependencies]\nh2.workspace = true\nhelper = { path = "../helper" }\n[patch.crates-io]\nopenraft = { path = "../vendor/openraft" }\n',
    "helper/Cargo.toml": '[package]\nname = "helper"\n[dependencies]\nopenraft = "0.9"\nserde = "1"\n[patch.crates-io]\nserde = { path = "../vendor/serde" }\n',
    "h2/Cargo.toml": '[package]\nname = "h2"\n',
    "vendor/openraft/Cargo.toml": '[package]\nname = "openraft"\n',
    "vendor/serde/Cargo.toml": '[package]\nname = "serde"\n',
  };
  const repoFiles = Object.keys(manifests);
  const dirs = rustPathDepDirs("app", repoFiles, (p) => manifests[p] ?? null);
  assert.deepEqual([...dirs].sort(), ["app", "h2", "helper", "vendor/openraft"]);
});

test("classify: PR 2887's app change ties the agent-session-scrubber spec, not intermittent (#2888-#2892)", () => {
  // The real misfiling: every agent-session-scrubber test failed on PR 2887
  // (feat/issue-2875), whose process-explorer/console change crashed the
  // Explorer view; its own commit fixed the e2e stubs before merge, so the
  // spec was never intermittent. Replays that PR's changed files, with the
  // real console Playwright config read through the parser.
  const repoFiles = ["console/package.json", "console/playwright.config.ts", "console/e2e/agent-session-scrubber.spec.ts", "process-explorer/package.json"];
  // The checked-in config AND manifest (not stubs), so an edit to either
  // that drops the process-explorer tie fails here (#2892).
  const read = (p) => (p === "console/package.json" || p === "console/playwright.config.ts" ? readFileSync(join(root, p), "utf8") : null);
  const subjectDirs = e2eSubjectDirs("console/e2e/agent-session-scrubber.spec.ts", repoFiles, read);
  assert.ok(subjectDirs.includes("console") && subjectDirs.includes("process-explorer"), String(subjectDirs));
  const changed = ["console/e2e/fixtures.ts", "console/src/lib/explorerSource.ts", "process-explorer/src/Explorer.tsx", "process-explorer/src/dataSource.tsx", "server/src/resource_deletion_tests.rs"];
  for (const name of [
    "badge opens the session; the playhead steps through the turn log",
    "clicking the element itself opens its session",
    "live at turn: a following playhead takes the new turn",
    "live at turn: a parked playhead stays put while turns arrive",
    "run picker loads only the selected run's transcript",
  ]) {
    const t = { name: `agent-session-scrubber.spec.ts > agent session scrubber › ${name}`, framework: "playwright", file: "agent-session-scrubber.spec.ts" };
    assert.equal(classify(t, changed, { repoFiles, subjectDirs }).intermittent, false, name);
  }
});

test("test diagnostics quoting cargo-like `error:` text are never build failures (#2744)", () => {
  // Cargo prints its diagnostics at column 0; a test's diagnostics (TAP YAML
  // blocks, spec-reporter output, indented panic messages) are always indented.
  const log = [
    "not ok 1 - fetches metadata",
    "  ---",
    "  duration_ms: 1.2",
    "  failureType: 'testCodeFailure'",
    "  error: |-",
    "    error: failed to connect to metadata service",
    "    error: could not compile `fake` due to 1 previous error",
    "    error: failed to run custom build command for `fake v1`",
    "    error: no matching package named `fake` found",
    "  error: failed to connect to metadata service",
    "  ...",
    "  \u2716 fetches metadata (1.2ms)",
    "    error: failed to connect to metadata service",
    "test\tRun\t2026-12-08T03:32:19.1Z     error: failed to connect to metadata service",
  ].join("\n");
  assert.deepEqual(parseBuildFailures(log), []);
  const v = runVerdicts(log, parseLog(log), () => ({ intermittent: true, reason: "suspect" }));
  assert.equal(v.filter((x) => !x.c.intermittent).length, 0);
});

// Review of https://github.com/nanobpm/nano-bpm/pull/3062 (#2991): an
// unresolved Playwright config must never collapse to "ties nothing" and let
// an unrelated change file the failure as intermittent — uncertainty is red.
test("fail-safe: an unresolved Playwright config keeps an e2e failure a real red (#2991)", () => {
  const repoFiles = ["console/package.json", "console/playwright.config.ts", "console/e2e/scrubber.spec.ts", "process-explorer/package.json", "process-explorer/src/Explorer.tsx"];
  const t = { name: "scrubber.spec.ts > scrubs", framework: "junit", file: "console/e2e/scrubber.spec.ts" };
  const verdict = (cfg) =>
    failSafe(
      suspectClassifier({
        changed: ["process-explorer/src/Explorer.tsx"],
        ctxFor: () => ({}),
        repoFiles: () => repoFiles,
        fileAt: (p) => (p === "console/playwright.config.ts" ? cfg : p === "console/package.json" ? "{}" : null),
      }),
    )(t);
  for (const cfg of [
    `import shared from "./shared.config";\nexport default { testDir: "./e2e", ...shared };`,
    `export default { projects: [{ testDir: "./e2e" }].filter(() => false) };`,
    `export default makeConfig();`,
  ]) {
    const c = verdict(cfg);
    assert.equal(c.intermittent, false, cfg);
    assert.match(c.reason, /cannot determine/, cfg);
  }
});

test("classify: the real console e2e setup ties agent-session-scrubber.spec.ts to PR 2887's change (#2891)", () => {
  // The misfiling behind #2891: PR 2887 (feat/issue-2875) added Explorer
  // process/version selectors whose `/console/api/process-definitions(-versions)`
  // reads hit the `{}` e2e catch-all, so the Explorer view crashed and every
  // agent-session-scrubber spec failed at setup, deterministically, until commit
  // 2d81cf8e stubbed them. The watcher filed it as intermittent because the
  // change touched neither the spec nor a same-named subject. Resolved against
  // the REAL repository manifest and Playwright config (not fixtures), so a
  // drift in either that unties console specs from their app fails here.
  const spec = "console/e2e/agent-session-scrubber.spec.ts";
  const t = {
    name: "agent-session-scrubber.spec.ts > agent session scrubber › live at turn: a parked playhead stays put while turns arrive",
    framework: "junit",
    file: "agent-session-scrubber.spec.ts",
  };
  const repoFiles = [spec, "console/package.json", "console/playwright.config.ts", "process-explorer/package.json"];
  const read = (p) => readFileSync(join(root, p), "utf8");
  const subjectDirs = e2eSubjectDirs(spec, repoFiles, read);
  assert.ok(subjectDirs.includes("console"), `subjectDirs: ${JSON.stringify(subjectDirs)}`);
  assert.ok(subjectDirs.includes("process-explorer"), `subjectDirs: ${JSON.stringify(subjectDirs)}`);
  const ctx = { repoFiles, subjectDirs };
  for (const changed of [["console/src/lib/explorerSource.ts"], ["process-explorer/src/Explorer.tsx"], ["console/e2e/fixtures.ts"]]) {
    assert.equal(classify(t, changed, ctx).intermittent, false, changed[0]);
  }
  assert.equal(classify(t, ["website/src/index.ts"], ctx).intermittent, true);
});

test("fatal Cargo errors without a `could not compile` summary are real reds (#3065)", () => {
  const log = [
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "thread 'tests::t' panicked at crate-a/src/a.rs:1:1",
    "------------",
    "Summary [ 2.0s] 1 test run: 0 passed, 1 failed",
    "FAIL [ 1.0s] crate-a::bin tests::t",
    "error: test run failed",
    "error: linking with `cc` failed: exit status: 1",
    "error: could not exec the linker `cc`",
    "error: process didn't exit successfully: `/home/r/.rustup/toolchains/stable/bin/rustc --crate-name big --edition=2021 src/lib.rs` (signal: 9, SIGKILL: kill)",
    "error: process didn't exit successfully: `/home/r/.cargo/bin/sccache /home/r/.rustup/toolchains/stable/bin/rustc --crate-name big src/lib.rs` (signal: 6, SIGABRT: process abort signal)",
    "error: process didn't exit successfully: `/w/target/debug/deps/crate_a-0123abcd` (signal: 11, SIGSEGV: invalid memory reference)",
    "error: process didn't exit successfully: `/w/rustc/target/debug/deps/crate_a-0123abcd` (signal: 11, SIGSEGV: invalid memory reference)",
    "error: process didn't exit successfully: `/w/target/debug/deps/rustc-0123abcd --nocapture` (signal: 11, SIGSEGV: invalid memory reference)",
    "error: could not find `Cargo.toml` in `/w` or any parent directory",
  ].join("\n");
  assert.deepEqual(parseBuildFailures(log).map((b) => b.name), [
    "cargo: linking with `cc` failed: exit status: 1",
    "cargo: could not exec the linker `cc`",
    "cargo: rustc did not exit successfully (signal: 9, SIGKILL: kill)",
    "cargo: rustc did not exit successfully (signal: 6, SIGABRT: process abort signal)",
    "cargo: could not find `Cargo.toml` in `/w` or any parent directory",
  ]);
  const v = runVerdicts(log, [{ name: "tests::t", framework: "nextest" }], () => ({ intermittent: true, reason: "suspect" }));
  assert.ok(v.filter((x) => !x.c.intermittent).length >= 5);
});

test("a missing parser module fails loudly with the npm ci hint, not an uncertain classification (#3248)", () => {
  __setTypescriptModuleForTest("@typescript/definitely-not-installed-3248");
  try {
    const cfg = `import { defineConfig } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e" });`;
    assert.throws(() => playwrightTestDirs(cfg), (e) => e instanceof MissingScriptsDepsError && e.message.includes(MISSING_SCRIPTS_DEPS));
    assert.throws(
      () => failSafe(() => playwrightTestDirs(cfg))({}),
      (e) => e instanceof MissingScriptsDepsError && e.message.includes("cd scripts && npm ci"),
    );
  } finally {
    __setTypescriptModuleForTest(null);
  }
  assert.deepEqual(playwrightTestDirs(`import { defineConfig } from "@playwright/test";\nexport default defineConfig({ testDir: "./e2e" });`), ["./e2e"]);
});

test("e2eSuiteCrate: an e2e package declares the Rust crate it drives in package.json (#3445)", () => {
  const files = ["e2e/security-basic/package.json", "e2e/security-basic/playwright.config.ts", "e2e/security-basic/basic.spec.ts", "e2e/other/package.json", "e2e/other/a.spec.ts"];
  const whole = JSON.stringify({ nanobpm: { e2eCrates: { ".": "nanobpm-gateway-rest-server" } } });
  const read = (p) => (p === "e2e/security-basic/package.json" ? whole : p === "e2e/other/package.json" ? "{}" : null);
  assert.equal(e2eSuiteCrate("e2e/security-basic/basic.spec.ts", files, read), "nanobpm-gateway-rest-server");
  // No declaration, or no package at all: no crate tie.
  assert.equal(e2eSuiteCrate("e2e/other/a.spec.ts", files, read), undefined);
  assert.equal(e2eSuiteCrate("nowhere/a.spec.ts", files, read), undefined);
  assert.equal(e2eSuiteCrate(undefined, files, read), undefined);
  // The deepest matching testDir wins.
  const nested = JSON.stringify({ nanobpm: { e2eCrates: { ".": "a", "e2e/deep": "b" } } });
  const fs2 = ["pkg/package.json", "pkg/e2e/deep/x.spec.ts", "pkg/e2e/y.spec.ts"];
  assert.equal(e2eSuiteCrate("pkg/e2e/deep/x.spec.ts", fs2, () => nested), "b");
  assert.equal(e2eSuiteCrate("pkg/e2e/y.spec.ts", fs2, () => nested), "a");
  // Uncertainty fails safe (a real red), never drops the tie silently.
  assert.throws(() => e2eSuiteCrate("e2e/security-basic/basic.spec.ts", files, () => null), /cannot read/);
  assert.throws(() => e2eSuiteCrate("e2e/security-basic/basic.spec.ts", files, () => "{"), /cannot parse/);
  assert.throws(() => e2eSuiteCrate("e2e/security-basic/basic.spec.ts", files, () => JSON.stringify({ nanobpm: { e2eCrates: ["x"] } })), /must be an object/);
  assert.throws(() => e2eSuiteCrate("e2e/security-basic/basic.spec.ts", files, () => JSON.stringify({ nanobpm: { e2eCrates: { ".": 3 } } })), /crate name/);
  assert.throws(() => e2eSuiteCrate("e2e/security-basic/basic.spec.ts", files, () => JSON.stringify({ nanobpm: { e2eCrates: { "../../..": "x" } } })), /leaves the repository/);
  // A gateway-only change is attributed to the suite through the crate's closure.
  const cargo = {
    "server/Cargo.toml": `[package]\nname = "nanobpm-gateway-rest-server"\n[dependencies]\nnano-server-net = { path = "crates/nano-server-net" }\n`,
    "server/crates/nano-server-net/Cargo.toml": `[package]\nname = "nano-server-net"\n`,
  };
  const all = [...files, ...Object.keys(cargo)];
  const crateDirs = rustPathDepDirs(e2eSuiteCrate("e2e/security-basic/basic.spec.ts", all, read), all, (p) => cargo[p] ?? null);
  const t = { name: "basic.spec.ts > login", framework: "playwright", file: "e2e/security-basic/basic.spec.ts" };
  const ctx = { repoFiles: all, subjectDirs: ["e2e/security-basic"], crateDirs };
  assert.equal(classify(t, ["server/crates/nano-server-net/src/security/basic.rs"], ctx).intermittent, false);
  assert.equal(classify(t, ["website/src/index.ts"], ctx).intermittent, true);
});

test("e2eSuiteCrate: the console declares its TLS suite's crate in its real manifest (#3445)", async () => {
  const { readFileSync } = await import("node:fs");
  const root = new URL("../", import.meta.url);
  const read = (p) => readFileSync(new URL(p, root), "utf8");
  const files = ["console/package.json"];
  assert.equal(e2eSuiteCrate("console/e2e-tls/console-login.spec.ts", files, read), "nanobpm-gateway-rest-server");
  assert.equal(e2eSuiteCrate("console/e2e/call-activity-nav.spec.ts", files, read), undefined);
});

test("classify: a whole-tree guard that names the changed file's directory is the change's own red (#3425)", () => {
  // https://github.com/nanobpm/nano-bpm/actions/runs/49990513610: the change added a stray
  // server/crates/nano-server-raft/Cargo.lock; the dependabot guard names its directory, not the file.
  const t = { name: "every lockfile, pom and workflow/action directory is in dependabot.yml", framework: "node", file: "scripts/dependabot-coverage.test.mjs" };
  const excerpt = "  AssertionError [ERR_ASSERTION]: add these to .github/dependabot.yml: cargo /server/crates/nano-server-raft\n";
  const changed = ["server/crates/nano-server-raft/Cargo.lock", "server/Cargo.toml"];
  assert.equal(classify(t, changed, { excerpt }).intermittent, false);
  // An unrelated change in a sibling or parent directory is still no tie.
  assert.equal(classify(t, ["server/crates/nano-server-raft-x/src/a.rs"], { excerpt }).intermittent, true);
  assert.equal(classify(t, ["server/Cargo.toml"], { excerpt }).intermittent, true);
});

test("namesDir: the changed file's directory, as a whole path, never the repo root", () => {
  assert.equal(namesDir("cargo /server/crates/x\n", "server/crates/x/Cargo.lock"), true);
  assert.equal(namesDir("cargo server/crates/x: y", "server/crates/x/Cargo.lock"), true);
  assert.equal(namesDir("cargo /server/crates/xy", "server/crates/x/Cargo.lock"), false);
  assert.equal(namesDir("cargo /server/crates/x/src", "server/crates/x/Cargo.lock"), false);
  assert.equal(namesDir("npm /", "package-lock.json"), false);
  // A single-component directory is an ordinary word: only a path form ties it.
  assert.equal(namesDir("Error: server closed the connection", "server/README.md"), false);
  assert.equal(namesDir("see server: down", "server/README.md"), false);
  assert.equal(namesDir("cargo /server\n", "server/Cargo.lock"), true);
  assert.equal(namesDir("at /home/runner/work/a/b/server: x", "server/Cargo.lock"), true);
});

// #3058: a cold-read change in nano-server-console / nano-server-storage broke
// the gateway binary's inline `console_api::tests` deterministically; the
// watcher filed it as intermittent because the binary's own crate root and
// module were untouched. Both crates are path dependencies of the binary.
test("a change to a path dependency of a bin target's crate is not intermittent (#3058)", () => {
  const repoFiles = [
    "server/Cargo.toml",
    "server/src/main.rs",
    "server/src/console_api.rs",
    "server/crates/nano-server-console/Cargo.toml",
    "server/crates/nano-server-console/src/history.rs",
    "server/crates/nano-server-storage/Cargo.toml",
    "server/crates/nano-server-storage/src/history_cold.rs",
    "server/crates/nano-server-storage/src/readstore.rs",
  ];
  const manifests = {
    "server/Cargo.toml":
      '[package]\nname = "nanobpm-gateway-rest-server"\n[dependencies]\nnano-server-console = { path = "crates/nano-server-console" }\n',
    "server/crates/nano-server-console/Cargo.toml":
      '[package]\nname = "nano-server-console"\n[dependencies]\nnano-server-storage = { path = "../nano-server-storage" }\n',
    "server/crates/nano-server-storage/Cargo.toml": '[package]\nname = "nano-server-storage"\n[dependencies]\n',
  };
  const crateDirs = rustPathDepDirs("nanobpm-gateway-rest-server", repoFiles, (p) => manifests[p] ?? null);
  assert.deepEqual([...crateDirs].sort(), ["server", "server/crates/nano-server-console", "server/crates/nano-server-storage"]);
  const t = {
    framework: "nextest",
    binary: "nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server",
    test: "console_api::tests::archived_instances_are_served_from_the_history_archive",
    name: "nanobpm-gateway-rest-server::bin/nanobpm-gateway-rest-server console_api::tests::archived_instances_are_served_from_the_history_archive",
  };
  for (const f of [
    "server/crates/nano-server-console/src/history.rs",
    "server/crates/nano-server-storage/src/history_cold.rs",
    "server/crates/nano-server-storage/src/readstore.rs",
  ]) {
    const c = classify(t, [f], { repoFiles, crateDirs });
    assert.equal(c.intermittent, false, f);
    assert.match(c.reason, /path dependency/);
  }
});

// #2965: distinct full test names stay distinct (no prefix/substring collapse),
// and one failure never suppresses an unrelated one in the same run.
test("upsert: a run whose URL is a prefix of a listed run is still a new run (#2965)", () => {
  const issues = [{ number: 7, state: "OPEN", body: issueBody(T, [run(1234)]) }];
  const p = planUpsert(issues, T, run(123));
  assert.equal(p.action, "update", "run 123 is not run 1234");
  assert.ok(p.body.includes(`${run(123).url} — `));
  // And the listed run itself is still a no-op.
  assert.equal(planUpsert(issues, T, run(1234)).action, "noop");
});

test("upsert: a test name containing ` -->` keeps its full identity (#2965)", () => {
  const long = { ...T, name: "parses a --> b arrows" };
  const short = { ...T, name: "parses a" };
  const body = issueBody(long, [run(1)]);
  assert.equal(trackedName({ body }), long.name);
  const issues = [{ number: 7, state: "OPEN", body }];
  assert.equal(planUpsert(issues, short, run(2)).action, "create", "a prefix name never matches the longer test's issue");
  assert.equal(planUpsert(issues, long, run(2)).number, 7);
});

test("upsert: a test whose name is a prefix of a tracked test's name gets its own issue (#2965)", () => {
  const issues = [{ number: 7, state: "OPEN", body: issueBody({ ...T, name: "suite > abort race twice" }, [run(1)]) }];
  assert.equal(planUpsert(issues, { ...T, name: "suite > abort race" }, run(2)).action, "create");
  assert.equal(planUpsert(issues, { ...T, name: "abort race twice" }, run(2)).action, "create");
});

test("classifyFailures: same leaf in different files, and nextest tests in different binaries, stay distinct (#2965)", () => {
  const a = { name: "suite > leaf", framework: "node", file: "a.test.mjs" };
  const b = { name: "suite > leaf", framework: "node", file: "b.test.mjs" };
  const r1 = { name: "crate-a::it tests::x", framework: "nextest", binary: "crate-a::it", test: "tests::x", file: null };
  const r2 = { name: "crate-b::it tests::x", framework: "nextest", binary: "crate-b::it", test: "tests::x", file: null };
  const r3 = { name: "crate-a::it tests::x_y", framework: "nextest", binary: "crate-a::it", test: "tests::x_y", file: null };
  const out = classifyFailures([a, b, r1, r2, r3], () => ({ intermittent: true, reason: "suspect" }));
  assert.equal(out.length, 5);
  assert.ok(out.every((o) => o.c.intermittent));
});

test("classifyFailures: a real red in one test never suppresses an unrelated suspect in the same run (#2965)", () => {
  const real = { name: "suite > leaf", framework: "node", file: "a.test.mjs" };
  const other = { name: "suite > leaf", framework: "node", file: "b.test.mjs" };
  const prefix = { name: "suite > leaf extra", framework: "node", file: "a.test.mjs" };
  const out = classifyFailures([real, other, prefix], (t) =>
    t === real || (t.file === "a.test.mjs" && t.name === "suite > leaf") ? { intermittent: false, reason: "tied" } : { intermittent: true, reason: "suspect" },
  );
  const by = (f, n) => out.find((o) => o.t.file === f && o.t.name === n).c.intermittent;
  assert.equal(by("a.test.mjs", "suite > leaf"), false);
  assert.equal(by("b.test.mjs", "suite > leaf"), true);
  assert.equal(by("a.test.mjs", "suite > leaf extra"), true);
});

test("backfillRuns: a run that throws is reported and the remaining runs are still processed (#2966)", () => {
  const seen = [];
  const logs = [];
  const failed = backfillRuns({
    ids: [1, 2, 3],
    log: (m) => logs.push(m),
    process: (id) => { seen.push(id); if (id === 2) throw new Error("logs expired"); },
  });
  assert.deepEqual(seen, [1, 2, 3]);
  assert.deepEqual(failed, [{ id: 2, error: "logs expired" }]);
  assert.match(logs[0], /backfill: run 2 failed: logs expired/);
});

test("backfillRuns: a MissingScriptsDepsError aborts (environment fault, not per-run)", () => {
  assert.throws(
    () => backfillRuns({ ids: [1, 2], log: () => {}, process: () => { throw new MissingScriptsDepsError("missing"); } }),
    MissingScriptsDepsError,
  );
});

test("backfillOutcome: failures become annotations, a summary and a failing exit code", () => {
  const ok = backfillOutcome({ repo: "o/r", total: 2, failed: [] });
  assert.equal(ok.exitCode, 0);
  assert.deepEqual(ok.annotations, []);
  const bad = backfillOutcome({ repo: "o/r", total: 3, failed: [{ id: 7, error: "boom" }] });
  assert.equal(bad.exitCode, 1);
  assert.deepEqual(bad.annotations, ["::error::backfill: run https://github.com/o/r/actions/runs/7 could not be processed: boom"]);
  assert.match(bad.summary, /1 of 3 run\(s\) could not be processed/);
  assert.match(bad.summary, /actions\/runs\/7/);
});

test("backfill: main processes runs through backfillRuns, never a bare abort-on-first-error loop", () => {
  const src = readFileSync(join(root, "scripts/intermittent-tests.mjs"), "utf8");
  const block = src.slice(src.indexOf('o.cmd === "backfill"'), src.indexOf('o.cmd === "list"'));
  assert.match(block, /backfillRuns\(/);
  assert.match(block, /backfillOutcome\(/);
  assert.doesNotMatch(block, /for \(const id of ids\) processRun/);
});

// #2991: Cargo manifests are read with a real TOML parser, so every TOML
// spelling of a dependency means what Cargo reads, and anything uncertain is
// a real red (a throw), never a silently smaller closure.
test("parseCargoDeps reads dotted keys, inline tables and legacy table names (#2991)", () => {
  const { deps, workspaceDeps, patches, packageName } = parseCargoDeps(
    [
      "package.name = 'dotted'",
      "[dependencies]",
      "a.path = '../a'",
      "b.path = \"../b\"",
      "b.package = 'bee'",
      "c = { workspace = true }",
      "[dev_dependencies]",
      "d = { path = '../d' }",
      "[target.'cfg(windows)'.build-dependencies]",
      "e = { path = '../e' }",
      "[workspace]",
      "dependencies = { w = { path = 'w' } }",
      "[patch.\"https://example.com/x\".p]",
      "path = 'vendor/p'",
      "[lib]",
      "path = 'src/notadep.rs'",
    ].join("\n"),
  );
  assert.equal(packageName, "dotted");
  assert.equal(deps.find((d) => d.key === "a")?.path, "../a");
  assert.equal(deps.find((d) => d.key === "b")?.pkg, "bee");
  assert.equal(deps.find((d) => d.key === "c")?.workspace, true);
  assert.equal(deps.find((d) => d.key === "d")?.dev, true);
  assert.equal(deps.find((d) => d.key === "e")?.path, "../e");
  assert.equal(workspaceDeps.find((d) => d.key === "w")?.path, "w");
  assert.equal(patches.find((d) => d.key === "p")?.path, "vendor/p");
  assert.ok(!deps.some((d) => d.path === "src/notadep.rs"));
});

test("parseCargoDeps: a comment-like '#' inside a string is not a comment (#2991)", () => {
  const { deps } = parseCargoDeps('[dependencies]\nx = { path = "../x#y" } # trailing\n');
  assert.equal(deps[0].path, "../x#y");
});

test("parseCargoDeps fails closed on invalid TOML and unexpected shapes (#2991)", () => {
  assert.throws(() => parseCargoDeps("[dependencies\na = 1\n"));
  assert.throws(() => parseCargoDeps('[dependencies]\na = { path = 1 }\n'), /path is not a string/);
  assert.throws(() => parseCargoDeps("dependencies = 3\n"), /not a table/);
  assert.throws(() => parseCargoDeps("[dependencies]\na = 3\n"), /neither a version string nor a table/);
});

test("rustPathDepDirs: an unparsable manifest in the closure is uncertain, never dropped (#2991)", () => {
  const manifests = {
    "app/Cargo.toml": '[package]\nname = "app"\n[dependencies]\nlib = { path = "../lib" }\n',
    "lib/Cargo.toml": '[package\nname = "lib"\n',
  };
  const repoFiles = Object.keys(manifests);
  assert.throws(() => rustPathDepDirs("app", repoFiles, (p) => manifests[p] ?? null), /cannot parse lib\/Cargo.toml/);
});

test("rustPathDepDirs: a dotted-key path dependency joins the closure (#2991)", () => {
  const manifests = {
    "app/Cargo.toml": 'package.name = "app"\ndependencies.lib.path = "../lib"\n',
    "lib/Cargo.toml": '[package]\nname = "lib"\n',
  };
  const repoFiles = Object.keys(manifests);
  const dirs = rustPathDepDirs("app", repoFiles, (p) => manifests[p] ?? null);
  assert.deepEqual([...dirs].sort(), ["app", "lib"]);
  const t = { framework: "nextest", binary: "app", test: "t::x", name: "app t::x" };
  assert.equal(classify(t, ["lib/src/lib.rs"], { repoFiles, crateDirs: dirs }).intermittent, false);
});

test("suspectClassifier: an unknown Cargo closure is resolved once per crate and every suspect stays a real red (#3605)", () => {
  const log = ["FAIL [ 0.1s] app::tests one", "FAIL [ 0.1s] app::tests two"].join("\n");
  const failures = parseLog(log);
  const repoFiles = ["app/Cargo.toml", "app/src/lib.rs"];
  const reads = new Map();
  const fileAt = (p) => {
    reads.set(p, (reads.get(p) ?? 0) + 1);
    return p === "app/Cargo.toml" ? "[package\nname = " : null;
  };
  const v = runVerdicts(log, failures, suspectClassifier({ changed: ["docs/unrelated.md"], ctxFor: () => ({}), repoFiles: () => repoFiles, fileAt }));
  assert.equal(v.length, 2);
  for (const { c } of v) {
    assert.equal(c.intermittent, false);
    assert.match(c.reason, /unattributed: .*Cargo\.toml/);
  }
  assert.equal(v[0].c.reason, v[1].c.reason, "the memoised failure is rethrown unchanged");
  assert.equal(reads.get("app/Cargo.toml"), 1);
  // The closure itself is resolved once: the classifier rethrows the very same
  // error object for every suspect of the crate, rather than re-parsing the
  // cached manifest and building a fresh (equal-looking) error per suspect.
  const classifyOne = suspectClassifier({ changed: ["docs/unrelated.md"], ctxFor: () => ({}), repoFiles: () => repoFiles, fileAt });
  const caught = failures.map((t) => {
    try {
      classifyOne(t);
    } catch (e) {
      return e;
    }
    return assert.fail("an unknown closure must throw");
  });
  assert.ok(caught[0] instanceof Error);
  assert.strictEqual(caught[1], caught[0], "the memoised closure failure is the same error object");
});

// ---------------------------------------------------------------------------
// #3659: group by run, require recurrence, dedupe
// ---------------------------------------------------------------------------
import {
  runBreakage,
  recurs,
  withRetry,
  planRun,
  trackedTests,
  parseLedger,
  ledgerBody,
  pruneLedger,
  groupIssueBody,
  RUN_BREAKAGE_MAX_TESTS,
  LEDGER_MAX_BODY_CHARS,
} from "./intermittent-tests.mjs";

const ref3659 = (n, branch, date = "2026-12-17") => ({ url: `https://github.com/o/r/actions/runs/${n}`, branch, headRepo: "o/r", sha: `s${n}`, event: "push", onBase: true, date });
const T1 = { name: "a::flaky", file: "tests/a.test.mjs" };
const T2 = { name: "a::flaky2", file: "tests/a.test.mjs" };

test("#3659: the recorded #567-#607 runner-breakage batch files no issue", () => {
  const fx = JSON.parse(readFileSync(join(dirname(fileURLToPath(import.meta.url)), "fixtures/intermittent-runs/runner-breakage-batch.json"), "utf8"));
  const issues = [];
  let ledger = [];
  let filed = 0;
  let breakages = 0;
  for (const r of fx.runs) {
    const p = planRun({ issues, ledger, suspects: r.suspects, run: r.ref, defaultBranch: fx.defaultBranch });
    if (p.breakage) breakages++;
    filed += p.actions.filter((a) => a.action === "create").length;
    ledger = p.ledger;
  }
  // The incident as filed: 40 distinct tests (issues #567-#607 less the
  // unrelated #590), all in agent-workers.test.mjs, over 8 runs on two branches.
  const tests = new Set(fx.runs.flatMap((r) => r.suspects.map((t) => `${t.file}::${t.name}`)));
  assert.equal(tests.size, 40);
  assert.ok(tests.has("agent-workers.test.mjs::runAgentJob (host) idle-timeout kills a silent harness"));
  assert.deepEqual([...new Set(fx.runs.map((r) => r.ref.branch))].sort(), ["feat/issue-393", "feat/issue-407"]);
  assert.equal(fx.runs.length, 8);
  // The old per-test filer would have created one issue per test.
  let old = [];
  for (const r of fx.runs) for (const t of r.suspects) {
    const up = planUpsert(old, t, r.ref);
    if (up.action === "create") old.push({ number: old.length + 1, state: "OPEN", body: up.body });
    else if (up.action === "update") old.find((i) => i.number === up.number).body = up.body;
  }
  assert.equal(old.length, 40);
  assert.equal(breakages, 8);
  assert.equal(filed, 0);
  assert.deepEqual(ledger, []);
});

test("#3659: run-level breakage by count and by file spread", () => {
  const many = Array.from({ length: RUN_BREAKAGE_MAX_TESTS + 1 }, (_, i) => ({ name: `t${i}`, file: "f.mjs" }));
  assert.equal(runBreakage(many).breakage, true);
  assert.equal(runBreakage(many.slice(0, RUN_BREAKAGE_MAX_TESTS)).breakage, false);
  assert.equal(runBreakage([T1, { name: "b", file: "tests/b.test.mjs" }]).breakage, true);
  assert.equal(runBreakage([T1]).breakage, false);
  // A log-only (file-less) suspect is not evidence of a second file.
  assert.equal(runBreakage([T1, { name: "logonly" }]).breakage, false);
  assert.equal(runBreakage([{ name: "x" }, { name: "y", file: null }]).breakage, false);
});

test("#3659: recurrence needs two branches or the default branch", () => {
  assert.equal(recurs([ref3659(1, "feat/x"), ref3659(2, "feat/x"), ref3659(3, "feat/x")], "main"), false);
  assert.equal(recurs([ref3659(1, "feat/x"), ref3659(2, "feat/y")], "main"), true);
  assert.equal(recurs([ref3659(1, "main")], "main"), true);
});

test("#3659: a single feature branch failing repeatedly stays a candidate", () => {
  let ledger = [];
  for (const n of [1, 2, 3]) {
    const p = planRun({ issues: [], ledger, suspects: [T1], run: ref3659(n, "feat/x"), defaultBranch: "main" });
    assert.deepEqual(p.actions.map((a) => a.action), ["candidate"]);
    ledger = p.ledger;
  }
  assert.equal(ledger[0].runs.length, 3);
  const p = planRun({ issues: [], ledger, suspects: [T1], run: ref3659(4, "feat/y"), defaultBranch: "main" });
  assert.equal(p.actions[0].action, "create");
  assert.equal(p.actions[0].body.split("\n").filter((l) => l.startsWith("- https://")).length, 4);
  assert.deepEqual(p.ledger, []);
});

test("#3659: one failure on the default branch files at once", () => {
  const p = planRun({ issues: [], ledger: [], suspects: [T1], run: ref3659(1, "main"), defaultBranch: "main" });
  assert.equal(p.actions[0].action, "create");
});

test("#3659: a fork pull_request run on a branch named main does not count as the default branch", () => {
  const fork = { ...ref3659(1, "main"), event: "pull_request", onBase: false };
  const p = planRun({ issues: [], ledger: [], suspects: [T1], run: fork, defaultBranch: "main" });
  assert.equal(p.actions.some((a) => a.action === "create"), false);
  assert.equal(p.ledger.length, 1);
  assert.equal(p.ledger[0].runs[0].onBase, false);
  // A legacy ledger run without the flag counts as not-on-base.
  const { onBase: _drop, ...legacy } = ref3659(2, "main");
  assert.equal(recurs([legacy], "main"), false);
  // The same sighting from a base-repo push run still promotes.
  const q = planRun({ issues: [], ledger: [], suspects: [T1], run: ref3659(1, "main"), defaultBranch: "main" });
  assert.equal(q.actions[0].action, "create");
});

test("#3659: an already-tracked test appends without waiting for recurrence", () => {
  const issues = [{ number: 9, state: "OPEN", body: `${groupIssueBody([T1], [ref3659(1, "main")])}` }];
  const p = planRun({ issues, ledger: [], suspects: [T1], run: ref3659(2, "feat/x"), defaultBranch: "main" });
  assert.equal(p.actions[0].action, "update");
  assert.equal(p.actions[0].number, 9);
});

test("#3659: tests with an identical failing-run list share one issue", () => {
  let p = planRun({ issues: [], ledger: [], suspects: [T1, T2], run: ref3659(1, "feat/x"), defaultBranch: "main" });
  p = planRun({ issues: [], ledger: p.ledger, suspects: [T1, T2], run: ref3659(2, "feat/y"), defaultBranch: "main" });
  const creates = p.actions.filter((a) => a.action === "create");
  assert.equal(creates.length, 1);
  assert.deepEqual(creates[0].tests, [T1.name, T2.name]);
  const issue = { number: 5, state: "OPEN", body: creates[0].body };
  assert.deepEqual(trackedTests(issue), [T1, T2]);
  // A later recurrence of either test appends to the shared issue, once.
  const q = planRun({ issues: [issue], ledger: [], suspects: [T1, T2], run: ref3659(3, "main"), defaultBranch: "main" });
  assert.deepEqual(q.actions.map((a) => [a.action, a.number]), [["update", 5], ["noop", 5]]);
});

test("#3659: different run lists stay separate issues", () => {
  let p = planRun({ issues: [], ledger: [], suspects: [T1], run: ref3659(1, "feat/x"), defaultBranch: "main" });
  p = planRun({ issues: [], ledger: p.ledger, suspects: [T1, T2], run: ref3659(2, "feat/y"), defaultBranch: "main" });
  assert.deepEqual(p.actions.map((a) => a.action).sort(), ["candidate", "create"]);
});

test("#3659: the ledger round-trips through its issue body and prunes stale entries", () => {
  const entries = [{ name: T1.name, file: T1.file, runs: [ref3659(1, "feat/x", "2026-12-17")] }, { name: "old", file: null, runs: [ref3659(2, "feat/x", "2026-10-01")] }];
  assert.deepEqual(parseLedger(ledgerBody(entries)), entries);
  assert.deepEqual(parseLedger("no ledger here"), []);
  assert.deepEqual(pruneLedger(entries, "2026-12-18").map((e) => e.name), [T1.name]);
  assert.equal(pruneLedger(entries, "2026-12-18", { maxEntries: 0 }).length, 0);
});

test("#3659: expired candidates do not count towards recurrence", () => {
  const ledger = [{ name: T1.name, file: T1.file, runs: [ref3659(1, "feat/old", "2026-10-01")] }];
  const p = planRun({ issues: [], ledger, suspects: [T1], run: ref3659(2, "feat/new", "2026-12-17"), defaultBranch: "main" });
  assert.equal(p.actions.filter((a) => a.action === "create").length, 0);
  assert.deepEqual(p.ledger.map((e) => e.runs.length), [1]);
});

test("#3659: a log-only and a filed sighting of a uniquely named test are one candidate", () => {
  const logOnly = { name: T1.name };
  for (const [first, second] of [[logOnly, T1], [T1, logOnly]]) {
    const a = planRun({ issues: [], ledger: [], suspects: [first], run: ref3659(1, "feat/x"), defaultBranch: "main" });
    const b = planRun({ issues: [], ledger: a.ledger, suspects: [second], run: ref3659(2, "feat/y"), defaultBranch: "main" });
    const created = b.actions.filter((x) => x.action === "create");
    assert.equal(created.length, 1);
    assert.match(created[0].body, /tests\/a\.test\.mjs/);
  }
});

test("#3659: the ledger is bounded by serialized size and per-candidate run count", () => {
  const entries = Array.from({ length: 400 }, (_, i) => ({ name: `t${i}`, file: null, runs: [ref3659(i, "feat/x")] }));
  const kept = pruneLedger(entries, "2026-12-17");
  assert.ok(kept.length > 0 && kept.length < 400);
  assert.ok(ledgerBody(kept).length <= LEDGER_MAX_BODY_CHARS);
  const many = [{ name: "t", file: null, runs: Array.from({ length: 50 }, (_, i) => ref3659(i, "feat/x")) }];
  const one = pruneLedger(many, "2026-12-17");
  assert.equal(one[0].runs.length, 10);
  assert.equal(one[0].runs.at(-1).url, many[0].runs.at(-1).url);
  // Out-of-order drain/backfill: a recent run appended before older ones survives the cap.
  const recent = { ...ref3659(99, "feat/y"), date: "2026-12-17" };
  const older = Array.from({ length: 12 }, (_, i) => ({ ...ref3659(i, "feat/x"), date: "2026-12-01" }));
  const drained = pruneLedger([{ name: "t", file: null, runs: [recent, ...older] }], "2026-12-17");
  assert.equal(drained[0].runs.length, 10);
  assert.ok(drained[0].runs.some((r) => r.url === recent.url));
});

test("#3659: grouped issues adopt per-test files, and same-run updates merge", () => {
  const issue = { number: 7, state: "OPEN", body: groupIssueBody([{ name: "x" }, { name: "y" }], [ref3659(1, "feat/a"), ref3659(2, "feat/b")]) };
  const run = ref3659(3, "main");
  const p = planRun({ issues: [issue], ledger: [], suspects: [{ name: "x", file: "f.mjs" }, { name: "y", file: "f.mjs" }], run, defaultBranch: "main" });
  const last = p.actions.filter((a) => a.action === "update").at(-1);
  assert.deepEqual(trackedTests({ body: last.body }), [{ name: "x", file: "f.mjs" }, { name: "y", file: "f.mjs" }]);
  // A same-named test in another file no longer matches the grouped issue.
  assert.equal(planUpsert([{ ...issue, body: last.body }], { name: "x", file: "other.mjs" }, ref3659(4, "main")).action, "create");
});

test("#3659: a test name containing the ledger end delimiter round-trips intact", () => {
  const entries = [{ name: "a <!-- ledger:end --> b", file: null, runs: [ref3659(1, "feat/x")] }];
  assert.deepEqual(parseLedger(ledgerBody(entries)), entries);
});

test("#3659: a backfilled run 60 days before a sighting on another branch does not promote", () => {
  const ledger = [{ name: T1.name, file: T1.file, runs: [ref3659(1, "feat/x", "2026-12-17")] }];
  const p = planRun({ issues: [], ledger, suspects: [T1], run: ref3659(2, "feat/y", "2026-10-18"), defaultBranch: "main" });
  assert.equal(p.actions.some((a) => a.action === "create"), false);
  assert.ok(p.actions.some((a) => a.action === "candidate"));
});

test("repoDefaultBranch reads the repository endpoint and never guesses main", () => {
  assert.equal(repoDefaultBranch("o/r", (p) => (p === "repos/o/r" ? { default_branch: "master" } : {})), "master");
  assert.equal(repoDefaultBranch("o/r", () => ({})), null);
  assert.equal(repoDefaultBranch("o/r", () => { throw new Error("x"); }), null);
  // a feature branch named main does not shortcut recurrence when the default is master
  assert.equal(recurs([{ branch: "main", date: "2026-12-01" }], repoDefaultBranch("o/r", () => ({ default_branch: "master" }))), false);
  assert.equal(recurs([{ branch: "master", onBase: true, date: "2026-12-01" }], "master"), true);
});

test("#3841: the same branch name in two repositories counts as two branches", () => {
  const base = { ...ref3659(1, "feat/x"), headRepo: "o/r" };
  const fork = { ...ref3659(2, "feat/x"), headRepo: "someone/r" };
  assert.equal(recurs([base, fork], "main"), true);
  assert.equal(recurs([base, { ...ref3659(3, "feat/x"), headRepo: "O/R" }], "main"), false);
  // A legacy run without headRepo could be from either repo: fail closed.
  const { headRepo: _drop, ...legacy } = fork;
  assert.equal(recurs([base, legacy], "main"), false);
  assert.equal(recurs([legacy, base, fork], "main"), true);
  // A legacy-only branch never counts, beside a known branch or another legacy one.
  const { headRepo: _d2, ...legacyY } = ref3659(4, "feat/y");
  const { headRepo: _d3, ...legacyZ } = ref3659(5, "feat/z");
  assert.equal(recurs([base, legacyY], "main"), false);
  assert.equal(recurs([legacyY, legacyZ], "main"), false);
});

test("#3841: withRetry retries a bounded number of times, then warns and throws", () => {
  const logs = [];
  let calls = 0;
  const flaky = () => {
    calls++;
    if (calls < 3) throw new Error("boom");
    return "ok";
  };
  assert.equal(withRetry(flaky, { attempts: 3, log: (m) => logs.push(m), sleep: () => {} }), "ok");
  assert.equal(calls, 3);
  calls = 0;
  const down = () => {
    calls++;
    throw new Error("down");
  };
  assert.throws(() => withRetry(down, { attempts: 2, label: "ledger save", log: (m) => logs.push(m), sleep: () => {} }), /down/);
  assert.equal(calls, 2);
  assert.ok(logs.some((m) => m.startsWith("::warning::") && m.includes("ledger save") && m.includes("down")));
});
