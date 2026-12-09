// Tests for the intermittent-test watcher (#2528): log/JUnit parsing, the
// classification, and the idempotent issue upsert.
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import {
  classify,
  drainRuns,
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
  parseNextestLog,
  parseNodeTapLog,
  planUpsert,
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
