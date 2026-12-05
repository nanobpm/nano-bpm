#!/usr/bin/env node
// Intermittent-test watcher (#2528).
//
// A test that fails 1 time in N disappears on the next push: the branch goes
// green on a later commit and nobody looks at the red run again. A new push then
// works like a test retry, which AGENTS.md forbids ("No Test Retries", "No Such
// Thing as Flaky Tests"). This watcher makes every test failure on any branch
// visible and tracked:
//
// 1. Collect: on every failed workflow run, parse the failing tests from the run
//    logs (cargo-nextest `FAIL [...]` lines, node:test TAP `not ok` entries) and
//    from any JUnit report artifact (`junit*`).
// 2. Classify: when the change under test (the PR diff, else the head commit)
//    touches the test's file or the code it tests, the failure is most likely
//    the change's own work in progress and is skipped. Otherwise it is a
//    suspected intermittent failure.
// 3. Track: one issue per test, labelled `intermittent-test`, keyed by the
//    test's full name in a hidden marker, listing every failing run (URL,
//    branch, SHA). A second failure appends to the same issue. Issues are never
//    closed automatically: a fix PR with a red/green reproduction closes them.
// 4. List: `list` prints the open `intermittent-test` issues, for the nwf
//    operator and the stalled-PR check.
//
// This file is the ONE implementation. Other repositories adopt it by
// reference through the reusable workflow
// .github/workflows/intermittent-test-watcher.yml (`workflow_call`), never by
// copying it.
//
// Usage:
//   node scripts/intermittent-tests.mjs run --repo OWNER/NAME --run-id ID [--dry-run]
//   node scripts/intermittent-tests.mjs backfill --repo OWNER/NAME --since YYYY-MM-DD [--workflow NAME] [--dry-run]
//   node scripts/intermittent-tests.mjs list --repo OWNER/NAME
// `gh` must be authenticated (GH_TOKEN) with actions:read and issues:write.
import { execFileSync } from "node:child_process";
import { mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";

export const LABEL = "intermittent-test";
export const markerFor = (name) => `<!-- intermittent-test: ${name} -->`;
const MARKER_RE = /<!-- intermittent-test: (.+?) -->/;
const RUNS_BEGIN = "<!-- runs:begin -->";
const RUNS_END = "<!-- runs:end -->";

// ---------------------------------------------------------------------------
// Collect
// ---------------------------------------------------------------------------

// GitHub `--log` lines are `<job>\t<step>\t<timestamp> <text>`; plain logs are
// `<timestamp> <text>` or just `<text>`. Return the text only.
export function stripLogPrefix(line) {
  const tabbed = line.split("\t");
  let text = tabbed[tabbed.length - 1];
  text = text.replace(/^\uFEFF?\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ?/, "");
  return text;
}

/**
 * Failing tests in a cargo-nextest log. nextest prints each failure as
 * `FAIL [   3.850s] (12/99) <binary-id> <test-name>` (the `(n/m)` counter is
 * optional) and repeats it in the final summary, so results are de-duplicated.
 * TIMEOUT and SIG* (crash) terminations are failures too.
 */
export function parseNextestLog(log) {
  const out = new Map();
  const re = /^\s*(?:FAIL|TIMEOUT|SIG[A-Z]+|ABORT|LEAK-FAIL)\s+\[\s*[\d.]+m?s\]\s+(?:\(\s*\d+\/\d+\)\s+)?(\S+)\s+(\S+)\s*$/;
  for (const raw of log.split("\n")) {
    const m = stripLogPrefix(raw).match(re);
    if (!m) continue;
    const [, binary, test] = m;
    const name = `${binary} ${test}`;
    if (!out.has(name)) out.set(name, { name, framework: "nextest", binary, test, file: null });
  }
  return [...out.values()];
}

/**
 * Failing leaf tests in a node:test TAP log (the default reporter in CI).
 * A `not ok N - <name>` entry is followed by a YAML block with `location` and
 * `failureType`; parents whose only failure is a failing subtest
 * (`failureType: 'subtestsFailed'`) are not reported, their failing leaf is.
 * Nested subtests are indented; the reported name joins the ancestry with
 * " > " so a leaf name stays unique.
 */
export function parseNodeTapLog(log, { repoRoot } = {}) {
  const lines = log.split("\n").map(stripLogPrefix);
  const out = new Map();
  const stack = []; // stack[depth] = subtest name
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const sub = line.match(/^(\s*)# Subtest: (.*)$/);
    if (sub) {
      const depth = Math.floor(sub[1].length / 4);
      stack.length = depth;
      stack[depth] = relativeTestFile(unescapeTap(sub[2].trim()), repoRoot);
      continue;
    }
    const m = line.match(/^(\s*)not ok \d+ - (.*?)(?:\s+#\s+(?:SKIP|TODO).*)?$/);
    if (!m) continue;
    const indent = m[1].length;
    const depth = Math.floor(indent / 4);
    let location = null;
    let failureType = null;
    for (let j = i + 1; j < lines.length; j++) {
      const l = lines[j];
      const bodyIndent = l.match(/^(\s*)/)[1].length;
      if (l.trim() === "...") break;
      if (bodyIndent < indent + 2 && l.trim() !== "---") break;
      const loc = l.match(/^\s*location:\s*'?(.*?)'?\s*$/);
      if (loc && location === null) location = loc[1];
      const ft = l.match(/^\s*failureType:\s*'?(.*?)'?\s*$/);
      if (ft && failureType === null) failureType = ft[1];
    }
    if (failureType === "subtestsFailed") continue;
    const ancestry = stack.slice(0, depth).filter(Boolean);
    // TAP escapes `#` and `\\` in names; a whole-file failure is named by its
    // absolute path, which is made repo-relative so it is stable across runners.
    const leaf = relativeTestFile(unescapeTap(m[2].trim()), repoRoot);
    const name = [...ancestry, leaf].join(" > ");
    const file = location
      ? relativeTestFile(location.replace(/:\d+:\d+$/, ""), repoRoot)
      : /^[\w./-]+\.[cm]?[jt]s$/.test(leaf)
        ? leaf
        : null;
    if (!out.has(name)) out.set(name, { name, framework: "node", file });
  }
  return [...out.values()];
}

export const unescapeTap = (s) => s.replace(/\\([#\\])/g, "$1");

// `/home/runner/work/<repo>/<repo>/a/b.test.mjs` → `a/b.test.mjs`.
export function relativeTestFile(path, repoRoot) {
  const p = path.replace(/^file:\/\//, "");
  if (repoRoot && p.startsWith(`${repoRoot}/`)) return p.slice(repoRoot.length + 1);
  const gha = p.match(/^\/home\/runner\/work\/[^/]+\/[^/]+\/(.*)$/);
  if (gha) return gha[1];
  return p;
}

const decodeXml = (s) =>
  s
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(Number(d)))
    .replace(/&amp;/g, "&");

function xmlAttrs(tag) {
  const attrs = {};
  for (const m of tag.matchAll(/([\w:-]+)\s*=\s*("([^"]*)"|'([^']*)')/g)) {
    attrs[m[1]] = decodeXml(m[3] ?? m[4] ?? "");
  }
  return attrs;
}

/**
 * Failing test cases in a JUnit XML report (nextest `[profile.*.junit]`,
 * `node --test --test-reporter=junit`). A `<testcase>` failed when it has a
 * `<failure>` or `<error>` child. nextest names a case by `classname` = binary
 * id and `name` = test path; node:test sets `file` on the case.
 */
export function parseJunit(xml) {
  const out = new Map();
  const re = /<testcase\b([^>]*?)(\/>|>([\s\S]*?)<\/testcase>)/g;
  for (const m of xml.matchAll(re)) {
    const body = m[3] ?? "";
    if (!/<(failure|error)\b/.test(body)) continue;
    const a = xmlAttrs(m[1]);
    const nextest = a.classname && a.classname.includes("::") && !a.file;
    const name = nextest ? `${a.classname} ${a.name}` : a.classname && a.classname !== a.name && !a.file ? `${a.classname} > ${a.name}` : a.name;
    const file = a.file ? relativeTestFile(a.file) : null;
    if (!out.has(name)) {
      out.set(
        name,
        nextest
          ? { name, framework: "nextest", binary: a.classname, test: a.name, file: null }
          : { name, framework: "junit", file },
      );
    }
  }
  return [...out.values()];
}

/** Every failing test found in a log (nextest and node:test formats). */
export function parseLog(log, opts) {
  return [...parseNextestLog(log), ...parseNodeTapLog(log, opts)];
}

// ---------------------------------------------------------------------------
// Classify
// ---------------------------------------------------------------------------

// Path segments too generic to tie a test to a file.
const GENERIC = new Set(["tests", "test", "mod", "lib", "main", "src", "bin", "it", "unit", "integration", "e2e"]);

const stem = (path) => basename(path).replace(/\.(test|spec)(?=\.)/, "").replace(/\.[^.]+$/, "");

/**
 * The file stems a test is tied to: its test file and the code under test.
 * - node:test: the test file's stem with `.test` removed (`agent-workers.test.mjs`
 *   → `agent-workers`, which matches `agent-workers.mjs` too).
 * - nextest: the integration-test binary (`crate::golden_replay` → `golden_replay`)
 *   and every non-generic module segment of the test path
 *   (`engine::join_guard::tests::x` → `engine`, `join_guard`).
 */
export function subjectStems(t) {
  const stems = new Set();
  if (t.file) stems.add(stem(t.file));
  if (t.framework === "nextest") {
    const kind = t.binary?.split("::")[1];
    if (kind) {
      const target = kind.replace(/^(bin|test|bench|example)\//, "");
      if (kind.includes("/")) stems.add(target.replace(/-/g, "_"));
      else if (kind !== "") stems.add(kind.replace(/-/g, "_"));
    }
    const segs = (t.test ?? "").split("::");
    segs.pop(); // the test fn itself names no file
    for (const s of segs) stems.add(s);
  }
  for (const g of GENERIC) stems.delete(g);
  stems.delete("");
  return stems;
}

/**
 * Decide whether a failure is a suspected intermittent failure.
 * `changedFiles` are the paths changed by the run's change (PR diff, else the
 * head commit). Returns { intermittent, reason }.
 */
export function classify(t, changedFiles) {
  const stems = subjectStems(t);
  for (const f of changedFiles ?? []) {
    if (t.file && f === t.file) return { intermittent: false, reason: `change touches the test file ${f}` };
    const s = stem(f).replace(/-/g, "_");
    for (const x of stems) {
      if (s === x.replace(/-/g, "_")) return { intermittent: false, reason: `change touches ${f}, tied to the test` };
    }
    // A Rust module directory (`engine/join_guard/mod.rs` or `join_guard/foo.rs`).
    for (const dir of f.split("/").slice(0, -1)) {
      if (stems.has(dir) && !GENERIC.has(dir) && t.framework === "nextest" && (t.test ?? "").split("::").includes(dir))
        return { intermittent: false, reason: `change touches ${f}, in the test's module` };
    }
  }
  return { intermittent: true, reason: "change touches neither the test nor its subject" };
}

// ---------------------------------------------------------------------------
// Track
// ---------------------------------------------------------------------------

export const runLine = (r) => `- ${r.url} — branch \`${r.branch}\` @ \`${String(r.sha).slice(0, 12)}\` (${r.event ?? "?"}, ${r.date ?? "?"})`;

export function issueTitle(t) {
  const max = 200;
  const title = `Intermittent test: ${t.name}`;
  return title.length > max ? `${title.slice(0, max - 1)}…` : title;
}

export function issueBody(t, runs) {
  return [
    markerFor(t.name),
    `The test \`${t.name}\` failed on a run whose change touches neither the test nor the code it tests, so it is a suspected **intermittent** failure.`,
    "",
    t.file ? `Test file: \`${t.file}\`` : null,
    "",
    "AGENTS.md: there is no such thing as a flaky test, and no test retries. Root-cause it (product or test defect) and close this issue with a fix PR that carries a red/green reproduction. This issue is never closed automatically; the watcher appends every further failure below.",
    "",
    "## Failing runs",
    "",
    RUNS_BEGIN,
    ...runs.map(runLine),
    RUNS_END,
    "",
    "_Maintained by `scripts/intermittent-tests.mjs` (https://github.com/nanobpm/nano-bpm/issues/2528)._",
  ]
    .filter((l) => l !== null)
    .join("\n");
}

/** The test name an issue tracks, from its hidden marker (or null). */
export function trackedName(issue) {
  const m = String(issue.body ?? "").match(MARKER_RE);
  return m ? m[1] : null;
}

/**
 * Pure upsert decision for one failure. `issues` are the existing
 * `intermittent-test` issues (any state) as { number, state, body }.
 * Returns one of:
 *   { action: "create", title, body }
 *   { action: "update", number, body }   — the run is appended
 *   { action: "noop", number, reason }   — the run is already listed
 * A closed issue for the same test is reopened by `update` (`reopen: true`):
 * the fix did not hold.
 */
export function planUpsert(issues, t, run) {
  const existing = issues.find((i) => trackedName(i) === t.name);
  if (!existing) return { action: "create", title: issueTitle(t), body: issueBody(t, [run]) };
  const body = String(existing.body ?? "");
  if (body.includes(run.url)) return { action: "noop", number: existing.number, reason: "run already listed" };
  const line = runLine(run);
  const next = body.includes(RUNS_END) ? body.replace(RUNS_END, `${line}\n${RUNS_END}`) : `${body}\n${line}`;
  return { action: "update", number: existing.number, body: next, reopen: String(existing.state).toUpperCase() === "CLOSED" };
}

// ---------------------------------------------------------------------------
// GitHub I/O (thin; everything above is pure and tested)
// ---------------------------------------------------------------------------

function gh(args, { input } = {}) {
  return execFileSync("gh", args, { encoding: "utf8", input, maxBuffer: 1 << 30, stdio: ["pipe", "pipe", "pipe"] });
}
const ghJson = (args) => JSON.parse(gh(args));

function runLogs(repo, id) {
  try {
    return gh(["run", "view", String(id), "-R", repo, "--log-failed"]);
  } catch {
    return gh(["run", "view", String(id), "-R", repo, "--log"]);
  }
}

function junitFromArtifacts(repo, id) {
  const arts = ghJson(["api", `repos/${repo}/actions/runs/${id}/artifacts`, "--jq", "[.artifacts[] | select(.name | test(\"^junit\")) | .name]"]);
  if (arts.length === 0) return [];
  const dir = mkdtempSync(join(process.env.RUNNER_TEMP ?? tmpdir(), "junit-"));
  try {
    const out = [];
    for (const name of arts) {
      try {
        gh(["run", "download", String(id), "-R", repo, "-n", name, "-D", join(dir, name)]);
      } catch {
        continue;
      }
      const walk = (d) => {
        for (const f of readdirSync(d)) {
          const p = join(d, f);
          if (statSync(p).isDirectory()) walk(p);
          else if (f.endsWith(".xml")) out.push(...parseJunit(readFileSync(p, "utf8")));
        }
      };
      walk(join(dir, name));
    }
    return out;
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function changedFiles(repo, run) {
  const pr = run.pull_requests?.[0];
  try {
    if (pr?.base?.sha) {
      return ghJson(["api", `repos/${repo}/compare/${pr.base.sha}...${run.head_sha}`, "--jq", "[.files[].filename]"]);
    }
    return ghJson(["api", `repos/${repo}/commits/${run.head_sha}`, "--jq", "[.files[].filename]"]);
  } catch {
    return [];
  }
}

function trackedIssues(repo) {
  return ghJson(["issue", "list", "-R", repo, "--label", LABEL, "--state", "all", "--limit", "1000", "--json", "number,state,body,title"]);
}

function ensureLabel(repo) {
  try {
    gh(["label", "create", LABEL, "-R", repo, "--color", "B60205", "--description", "Suspected intermittent test failure (#2528); closed only by a red/green fix PR"]);
  } catch {
    /* exists */
  }
}

/** Process one failed run. Returns the planned/applied actions. */
export function processRun(repo, id, { dryRun = false, issues = null, log = console.log } = {}) {
  const run = ghJson(["api", `repos/${repo}/actions/runs/${id}`]);
  if (run.conclusion !== "failure") {
    log(`run ${id}: conclusion ${run.conclusion}, nothing to do`);
    return [];
  }
  const failures = new Map();
  for (const t of [...junitFromArtifacts(repo, id), ...parseLog(runLogs(repo, id))]) if (!failures.has(t.name)) failures.set(t.name, t);
  if (failures.size === 0) {
    log(`run ${id}: no failing tests found (non-test failure)`);
    return [];
  }
  const changed = changedFiles(repo, run);
  const ref = { url: run.html_url, branch: run.head_branch, sha: run.head_sha, event: run.event, date: String(run.created_at).slice(0, 10) };
  const known = issues ?? trackedIssues(repo);
  const actions = [];
  if (!dryRun) ensureLabel(repo);
  for (const t of failures.values()) {
    const c = classify(t, changed);
    if (!c.intermittent) {
      log(`run ${id}: skip ${t.name}: ${c.reason}`);
      continue;
    }
    const plan = planUpsert(known, t, ref);
    actions.push({ test: t.name, ...plan });
    log(`run ${id}: ${plan.action} ${plan.number ? `#${plan.number} ` : ""}${t.name}`);
    if (plan.action === "create") {
      const number = dryRun
        ? -(known.length + 1)
        : Number(gh(["issue", "create", "-R", repo, "--title", plan.title, "--label", LABEL, "--body-file", "-"], { input: plan.body }).trim().split("/").pop());
      known.push({ number, state: "OPEN", body: plan.body });
    } else if (plan.action === "update") {
      if (!dryRun) {
        gh(["issue", "edit", String(plan.number), "-R", repo, "--body-file", "-"], { input: plan.body });
        if (plan.reopen) gh(["issue", "reopen", String(plan.number), "-R", repo]);
      }
      const i = known.find((x) => x.number === plan.number);
      i.body = plan.body;
      if (plan.reopen) i.state = "OPEN";
    }
  }
  return actions;
}

export function parseArgs(argv) {
  const [cmd, ...rest] = argv;
  const opts = { cmd };
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (a === "--dry-run") opts.dryRun = true;
    else if (a.startsWith("--")) opts[a.slice(2).replace(/-(\w)/g, (_, c) => c.toUpperCase())] = rest[++i];
    else throw new Error(`unexpected argument ${a}`);
  }
  return opts;
}

function main(argv) {
  const o = parseArgs(argv);
  if (!o.repo) throw new Error("--repo OWNER/NAME is required");
  if (o.cmd === "run") {
    if (!o.runId) throw new Error("--run-id is required");
    processRun(o.repo, o.runId, { dryRun: o.dryRun });
  } else if (o.cmd === "backfill") {
    if (!o.since) throw new Error("--since YYYY-MM-DD is required");
    const args = ["run", "list", "-R", o.repo, "--status", "failure", "--limit", "1000", "--created", `>=${o.since}`, "--json", "databaseId"];
    if (o.workflow) args.push("--workflow", o.workflow);
    const ids = ghJson(args).map((r) => r.databaseId).reverse();
    const issues = trackedIssues(o.repo);
    for (const id of ids) processRun(o.repo, id, { dryRun: o.dryRun, issues });
  } else if (o.cmd === "list") {
    const open = trackedIssues(o.repo).filter((i) => i.state === "OPEN");
    for (const i of open) console.log(`https://github.com/${o.repo}/issues/${i.number}\t${trackedName(i) ?? i.title}`);
  } else {
    throw new Error(`unknown command ${o.cmd} (run | backfill | list)`);
  }
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  try {
    main(process.argv.slice(2));
  } catch (e) {
    console.error(String(e?.stderr || e?.message || e));
    process.exit(1);
  }
}
