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
// 5. Gate (#2531): `gate` reports every open `intermittent-test` issue older
//    than --max-age-days (default 3), except the issues the PR itself closes,
//    so the fix can always merge. It is REPORT-ONLY (warning annotation + job
//    summary, exit 0) unless `--enforce true` (CI: the repo variable
//    INTERMITTENT_GATE_ENFORCE=true); only then does an overdue issue, or an
//    unreadable issue list, fail the check.
//
// This file is the ONE implementation. Other repositories adopt it by
// reference through the reusable workflow
// .github/workflows/intermittent-test-watcher.yml (`workflow_call`), never by
// copying it.
//
// Usage:
//   node scripts/intermittent-tests.mjs run --repo OWNER/NAME --run-id ID [--drain-days N] [--dry-run]
//   node scripts/intermittent-tests.mjs backfill --repo OWNER/NAME --since YYYY-MM-DD [--workflow NAME] [--dry-run]
//   node scripts/intermittent-tests.mjs list --repo OWNER/NAME
//   node scripts/intermittent-tests.mjs gate --repo OWNER/NAME [--pr N] [--event NAME] [--head-ref REF] [--max-age-days 3] [--enforce true|false]
// `gh` must be authenticated (GH_TOKEN) with actions:read and issues:write.
import { execFileSync } from "node:child_process";
import { appendFileSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync } from "node:fs";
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
 * `<failure>` or `<error>` child.
 * - nextest: the report is `<testsuites name="nextest-run">` (or the classname
 *   is a `crate::target` binary id); the case is `classname` = binary id and
 *   `name` = test path — the same identity and fields as `parseNextestLog`,
 *   including library binaries whose id has no `::`.
 * - node:test: nested `describe`s become nested `<testsuite>`s; the name joins
 *   that ancestry with " > ", the same identity as `parseNodeTapLog`.
 */
export function parseJunit(xml) {
  const out = new Map();
  const nextestReport = /<testsuites\b[^>]*\bname\s*=\s*["']nextest-run["']/.test(xml);
  const suites = [];
  const re = /<(\/?)(testsuite|testcase)\b([^>]*?)(\/?)>/g;
  let m;
  while ((m = re.exec(xml))) {
    const [, close, tag, attrText, selfClose] = m;
    if (tag === "testsuite") {
      if (close) suites.pop();
      else if (!selfClose) suites.push(xmlAttrs(attrText).name ?? "");
      continue;
    }
    if (close) continue;
    let body = "";
    if (!selfClose) {
      const end = xml.indexOf("</testcase>", re.lastIndex);
      body = end < 0 ? xml.slice(re.lastIndex) : xml.slice(re.lastIndex, end);
      if (end >= 0) re.lastIndex = end + "</testcase>".length;
    }
    if (!/<(failure|error)\b/.test(body)) continue;
    const a = xmlAttrs(attrText);
    const nextest = !a.file && !!a.classname && (nextestReport || a.classname.includes("::"));
    let t;
    if (nextest) {
      const name = `${a.classname} ${a.name}`;
      t = { name, framework: "nextest", binary: a.classname, test: a.name, file: null };
    } else if (a.file) {
      const name = [...suites.filter(Boolean), a.name].join(" > ");
      t = { name, framework: "junit", file: relativeTestFile(a.file) };
    } else {
      const name = a.classname && a.classname !== a.name ? `${a.classname} > ${a.name}` : a.name;
      // Playwright's junit reporter names the spec file in `classname`.
      // Maven Surefire names the Java class (`io.x.FooTest`, `io.x.FooTest$Inner`):
      // its source path, matched by suffix against `src/test/java/...`.
      const java = a.classname && /^[a-z_][\w]*(\.[a-z_][\w]*)*\.[A-Z][\w$]*$/.test(a.classname);
      const file = !a.classname
        ? null
        : /\.(spec|test)\.[cm]?[jt]sx?$/.test(a.classname)
          ? relativeTestFile(a.classname)
          : java
            ? `${a.classname.replace(/\$.*$/, "").replace(/\./g, "/")}.java`
            : null;
      t = { name, framework: "junit", file };
    }
    if (!out.has(t.name)) out.set(t.name, t);
  }
  return [...out.values()];
}

/** Failing tests in plain `cargo test` output (`test a::b ... FAILED`). */
export function parseCargoTestLog(log) {
  const out = new Map();
  for (const raw of log.split("\n")) {
    const m = stripLogPrefix(raw).match(/^\s*test (\S+) \.\.\. FAILED\s*$/);
    if (m && !out.has(m[1])) out.set(m[1], { name: m[1], framework: "cargo", binary: null, test: m[1], file: null });
  }
  return [...out.values()];
}

const stripAnsi = (s) => s.replace(/\u001b\[[0-9;]*m/g, "");

/**
 * Failing tests in node:test's `spec` reporter output (Node 24's default on a
 * TTY-less run with --test-reporter=spec). Its closing `✖ failing tests:`
 * section lists each failure as `test at <file>:<l>:<c>` then `✖ <name> (<ms>)`.
 */
export function parseNodeSpecLog(log, { repoRoot } = {}) {
  const lines = log.split("\n").map((l) => stripAnsi(stripLogPrefix(l)));
  const out = new Map();
  // The closing section names only the leaf, so recover each failure's suite
  // ancestry from the indented tree above it (`▶ suite` / `  ✖ leaf (1.2ms)`),
  // keyed by the exact `leaf (duration)` text, to match the TAP/JUnit identity.
  // `runLogs` concatenates every failed job, so a log may hold several
  // reports: each `failing tests:` section resolves against the tree printed
  // since the previous section only (ancestry and stack reset per report).
  let ancestry = new Map();
  const stack = [];
  const header = /^\s*\u2716 failing tests:\s*$/;
  const testAt = /^\s*test at (.+?):\d+:\d+\s*$/;
  let inSummary = false;
  for (let i = 0; i < lines.length; i++) {
    const l = lines[i];
    if (header.test(l)) {
      inSummary = true;
      continue;
    }
    const at = l.match(testAt);
    if (at) {
      const n = (lines[i + 1] ?? "").match(/^\s*\u2716 ((.*?)(?: \([\d.]+m?s\))?)\s*$/);
      if (!n) continue;
      i++;
      if (!inSummary) continue;
      const name = [...(ancestry.get(n[1]) ?? []), n[2]].join(" > ");
      if (!out.has(name)) out.set(name, { name, framework: "node", file: relativeTestFile(at[1], repoRoot) });
      continue;
    }
    const m = l.match(/^(\s*)([\u25b6\u2716]) (.*?)\s*$/);
    if (!m) continue;
    if (inSummary) {
      // A tree line after a summary starts the next concatenated report.
      inSummary = false;
      ancestry = new Map();
      stack.length = 0;
    }
    const depth = Math.floor(m[1].length / 2);
    stack.length = depth;
    if (m[2] === "\u25b6") stack[depth] = m[3].replace(/ \([\d.]+m?s\)$/, "");
    else if (!ancestry.has(m[3])) ancestry.set(m[3], stack.slice(0, depth));
  }
  return [...out.values()];
}

/** Failing tests in Vitest output (` FAIL  <file> > <suite> > <test>`). */
export function parseVitestLog(log) {
  const out = new Map();
  for (const raw of log.split("\n")) {
    const m = stripAnsi(stripLogPrefix(raw)).match(/^\s*FAIL\s+(\S+\.[cm]?[jt]sx?)\s+>\s+(.+?)\s*$/);
    if (!m) continue;
    const name = `${m[1]} > ${m[2]}`;
    if (!out.has(name)) out.set(name, { name, framework: "vitest", file: m[1] });
  }
  return [...out.values()];
}

/** Every failing test found in a log (nextest, cargo test, node:test TAP/spec, Vitest). */
export function parseLog(log, opts) {
  return [...parseNextestLog(log), ...parseCargoTestLog(log), ...parseNodeTapLog(log, opts), ...parseNodeSpecLog(log, opts), ...parseVitestLog(log)];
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
  // A Java test class `FooTest` / `FooTests` / `FooIT` is tied to `Foo`.
  if (t.file?.endsWith(".java")) stems.add(stem(t.file).replace(/(Tests?|IT)$/, ""));
  if (t.framework === "nextest" || t.framework === "cargo") {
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
 * Whether the crate directory `dir` (repo-relative, "" for the root) can hold
 * the crate `crate`. The package name is not on disk here, so a directory
 * matches when its name equals the crate name or is its `-`-separated suffix
 * (`engine-core` holds `nanobpmn-engine-core`; `server` holds
 * `nanobpm-gateway-rest-server`), with `-`/`_` treated alike.
 */
export function crateDirMatches(dir, crate) {
  const d = basename(dir || ".").replace(/_/g, "-");
  const c = crate.replace(/_/g, "-");
  if (d === "." || d === "") return true;
  return c === d || c.endsWith(`-${d}`);
}

/**
 * Decide whether a failure is a suspected intermittent failure.
 * `changedFiles` are the paths changed by the run's change (PR diff, else the
 * head commit). Returns { intermittent, reason }.
 */
export function classify(t, changedFiles) {
  if (!Array.isArray(changedFiles)) throw new Error("classify: the change's changed files are unknown; refusing to classify without evidence");
  const stems = subjectStems(t);
  const rust = t.framework === "nextest" || t.framework === "cargo";
  // A unit test (lib or bin target, or plain `cargo test` with no binary id)
  // may live in an inline `mod tests` of the crate root; tie it to that root OF
  // THE TEST'S OWN CRATE (nextest binary id `crate[::kind]`). Plain `cargo test`
  // output names no crate, so any crate root counts (fail toward "not intermittent").
  const crate = rust && t.binary ? t.binary.split("::")[0] : null;
  const kind = t.binary?.includes("::") ? t.binary.split("::")[1] : t.binary ? "lib" : null;
  const roots = !rust
    ? []
    : kind === null
      ? ["src/main.rs", "src/lib.rs"]
      : kind === "lib"
        ? ["src/lib.rs"]
        : kind.startsWith("bin/")
          ? ["src/main.rs", `src/bin/${kind.slice(4)}.rs`]
          : [];
  const isRoot = (f) =>
    roots.some((r) => {
      if (f !== r && !f.endsWith(`/${r}`)) return false;
      if (crate === null) return true;
      return crateDirMatches(f.slice(0, f.length - r.length).replace(/\/$/, ""), crate);
    });
  for (const f of changedFiles) {
    if (isRoot(f)) return { intermittent: false, reason: `change touches ${f}, the crate root of an inline test module` };
    // Playwright names the spec relative to its testDir, so match a path suffix.
    if (t.file && (f === t.file || f.endsWith(`/${t.file}`))) return { intermittent: false, reason: `change touches the test file ${f}` };
    const s = stem(f).replace(/-/g, "_");
    // Stem and module-directory ties only hold inside the test's own crate.
    if (crate !== null) {
      const at = f.split("/").findIndex((seg, i, a) => i < a.length - 1 && ["src", "tests", "benches", "examples"].includes(seg));
      if (at >= 0 && !crateDirMatches(f.split("/").slice(0, at).join("/"), crate)) continue;
    }
    for (const x of stems) {
      if (s === x.replace(/-/g, "_")) return { intermittent: false, reason: `change touches ${f}, tied to the test` };
    }
    // A Rust module directory (`engine/join_guard/mod.rs` or `join_guard/foo.rs`).
    for (const dir of f.split("/").slice(0, -1)) {
      if (stems.has(dir) && !GENERIC.has(dir) && rust && (t.test ?? "").split("::").includes(dir))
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

// A rename changes both paths: a test still importing the old name breaks.
export const FILES_JQ = "[.files[] | .filename, (.previous_filename // empty)]";

function changedFiles(repo, run) {
  // No try/catch: an unavailable diff is not evidence that the change is
  // unrelated, so the run fails loudly instead of classifying everything.
  const pr = run.pull_requests?.[0];
  if (pr?.base?.sha) {
    return ghJson(["api", `repos/${repo}/compare/${pr.base.sha}...${run.head_sha}`, "--jq", FILES_JQ]);
  }
  return ghJson(["api", `repos/${repo}/commits/${run.head_sha}`, "--jq", FILES_JQ]);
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

/**
 * The gh writes for an `update` plan, in order. Reopen comes BEFORE recording
 * the run: once the body lists the run, planUpsert no-ops it, so an edit that
 * landed before a failed reopen would leave the recurrence closed forever.
 */
export function updateCommands(repo, plan) {
  const cmds = [];
  if (plan.reopen) cmds.push([["issue", "reopen", String(plan.number), "-R", repo], undefined]);
  cmds.push([["issue", "edit", String(plan.number), "-R", repo, "--body-file", "-"], plan.body]);
  return cmds;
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
        for (const [args, input] of updateCommands(repo, plan)) gh(args, { input });
      }
      const i = known.find((x) => x.number === plan.number);
      i.body = plan.body;
      if (plan.reopen) i.state = "OPEN";
    }
  }
  return actions;
}

/**
 * Re-process drained runs oldest first. Skips the triggering run and runs of
 * unwatched workflows. A run already listed in some issue is still reprocessed:
 * one issue write may have failed mid-run, and planUpsert is a no-op for every
 * test whose issue already lists the run. One run that
 * throws (expired logs, unfetchable compare) is logged and skipped so it cannot
 * wedge the rest; the ids that failed are returned and only warned about: a
 * drained run never fails the watcher (only the triggering run is fatal).
 */
export function drainRuns({ runs, triggerId, workflows, process, log = console.error }) {
  const failed = [];
  for (const r of [...runs].reverse()) {
    const id = r.databaseId;
    if (String(id) === String(triggerId)) continue;
    if (!workflows.includes(r.workflowName)) continue;
    try {
      process(id);
    } catch (e) {
      log(`drain: run ${id} failed: ${String(e?.stderr || e?.message || e)}`);
      failed.push(id);
    }
  }
  return failed;
}

/**
 * The `workflow_run.workflows` list of a watcher workflow file: the ONE list of
 * watched workflows (the drift-guard test reads it through this too).
 */
export function watchedWorkflows(yml) {
  const block = yml.match(/workflow_run:\n(?:\s*#.*\n)*\s*workflows:\n((?:\s+- .*\n)+)/);
  if (!block) return [];
  return block[1].split("\n").map((l) => l.replace(/^\s+- /, "").trim()).filter(Boolean);
}

/**
 * The workflows a drain covers: the watch file's list (this repository), else
 * an explicit newline-separated list (names may contain commas) (a caller's `watched-workflows`),
 * else only the triggering workflow. The trigger is always included.
 */
export function drainWorkflows({ trigger, watchFile, list }) {
  const ws = watchFile ? watchedWorkflows(watchFile) : String(list ?? "").split("\n").map((x) => x.trim()).filter(Boolean);
  return ws.includes(trigger) ? ws : [trigger, ...ws];
}

// ---------------------------------------------------------------------------
// Gate (#2531)
// ---------------------------------------------------------------------------

export const GATE_MAX_AGE_DAYS = 3;
const DAY_MS = 86400000;

/**
 * Pure age-gate decision. `issues` are the OPEN `intermittent-test` issues as
 * { number, title, createdAt }; `exempt` are the issue numbers the PR under
 * test closes. An issue is overdue when it has been open for STRICTLY more
 * than `maxAgeDays` (an issue exactly `maxAgeDays` old still passes). An issue
 * whose creation time cannot be read is treated as overdue (fail closed).
 * Returns { ok, overdue: [{ number, title, ageDays }], exempted: [number] }.
 */
export function planGate({ issues, now, maxAgeDays = GATE_MAX_AGE_DAYS, exempt = [] }) {
  if (!Array.isArray(issues)) throw new Error("gate: the intermittent-test issue list is unavailable; refusing to pass without evidence");
  if (!Number.isFinite(maxAgeDays) || maxAgeDays < 0) throw new Error(`gate: invalid max age ${maxAgeDays}`);
  const exemptSet = new Set(exempt.map(Number));
  const overdue = [];
  const exempted = [];
  for (const i of issues) {
    const created = Date.parse(i.createdAt);
    const ageMs = Number.isFinite(created) ? now - created : Infinity;
    if (!(ageMs > maxAgeDays * DAY_MS)) continue;
    if (exemptSet.has(Number(i.number))) {
      exempted.push(Number(i.number));
      continue;
    }
    overdue.push({ number: Number(i.number), title: i.title, ageDays: ageMs / DAY_MS });
  }
  overdue.sort((a, b) => b.ageDays - a.ageDays);
  return { ok: overdue.length === 0, overdue, exempted };
}

/** The human-readable gate report (failure lists every overdue issue). */
export function gateReport(repo, plan, maxAgeDays = GATE_MAX_AGE_DAYS) {
  const lines = [];
  for (const n of plan.exempted) lines.push(`exempt: https://github.com/${repo}/issues/${n} is closed by this PR`);
  if (plan.ok) {
    lines.push(`ok: no open ${LABEL} issue is older than ${maxAgeDays} days`);
    return lines.join("\n");
  }
  lines.push(`FAIL: ${plan.overdue.length} open ${LABEL} issue(s) older than ${maxAgeDays} days:`);
  for (const o of plan.overdue) {
    const age = Number.isFinite(o.ageDays) ? `${o.ageDays.toFixed(1)} days` : "unknown age";
    lines.push(`  https://github.com/${repo}/issues/${o.number} (${age}) ${o.title ?? ""}`.trimEnd());
  }
  lines.push(
    "Fix the test or the code it exercises (red/green), in a PR that closes the issue (`Fixes #N`); that PR is exempt from this gate.",
    "Do NOT retry or re-run: AGENTS.md \"No Such Thing as Flaky Tests\" and \"No Test Retries\".",
  );
  return lines.join("\n");
}

/**
 * The PR numbers whose closing references exempt issues: the PR under test,
 * plus, for a merge-queue run, the PRs the batch carries. GitHub's native
 * queue names the PR in its ref (`gh-readonly-queue/main/pr-123-<sha>`);
 * Mergify's batch draft PR (`mergify/merge-queue/*`) carries its PRs in the
 * structured `pull_requests:` YAML metadata block of its body. Only that block
 * is read: `#N` references in titles or prose are NOT batch members. Missing or
 * unreadable metadata throws (fail closed).
 */
export function mergifyBatchMembers(body) {
  const text = String(body ?? "");
  const block = text.match(/^pull_requests:[ \t]*\r?\n((?:[ \t]+.*\r?\n?)*)/m);
  if (!block) throw new Error("Mergify batch PR body has no `pull_requests:` metadata; failing closed");
  const nums = [...block[1].matchAll(/^[ \t]*-[ \t]+number:[ \t]*(\d+)[ \t]*$/gm)].map((m) => Number(m[1]));
  if (nums.length === 0) throw new Error("Mergify batch PR metadata lists no pull requests; failing closed");
  return nums;
}

const MERGIFY_REF = /^(?:refs\/heads\/)?mergify\/merge-queue\//;
const MERGIFY_BOT = "mergify[bot]";

/**
 * Exempting PR numbers. Branch names are user-controlled, so a ref alone is
 * never trusted:
 * - native queue: only on a genuine `merge_group` event (no PR number);
 * - Mergify batch: only when `meta` (the PR as read from the GitHub API, not
 *   from CI inputs) is authored by the Mergify bot, from a branch in `repo`
 *   itself, on a `mergify/merge-queue/*` ref. An ordinary PR spoofing either
 *   prefix gets only its own exemptions.
 */
export function gatePrNumbers({ repo, pr, event, headRef, meta }) {
  const out = new Set();
  if (pr) out.add(Number(pr));
  if (event === "merge_group" && !pr) {
    const native = String(headRef ?? "").match(/^(?:refs\/heads\/)?gh-readonly-queue\/.+\/pr-(\d+)-[0-9a-f]+$/);
    if (native) out.add(Number(native[1]));
  }
  if (pr && isMergifyBatch(repo, meta)) {
    for (const n of mergifyBatchMembers(meta.body)) out.add(n);
  }
  out.delete(0);
  return [...out].filter(Number.isInteger);
}

/** True only for a PR the API reports as Mergify's own same-repo batch draft. */
export function isMergifyBatch(repo, meta) {
  if (!meta) return false;
  return (
    meta.authorLogin === MERGIFY_BOT &&
    meta.authorType === "Bot" &&
    String(meta.headRepo ?? "").toLowerCase() === String(repo ?? "").toLowerCase() &&
    MERGIFY_REF.test(String(meta.headRef ?? ""))
  );
}

const CLOSING_QUERY =
  "query($owner:String!,$name:String!,$pr:Int!){repository(owner:$owner,name:$name){pullRequest(number:$pr){closingIssuesReferences(first:100){nodes{number repository{nameWithOwner}}}}}}";

/** Issue numbers in `repo` that PR `pr` closes on merge (its closing references). */
function closingIssues(repo, pr) {
  const [owner, name] = repo.split("/");
  const nodes = ghJson(["api", "graphql", "-f", `query=${CLOSING_QUERY}`, "-f", `owner=${owner}`, "-f", `name=${name}`, "-F", `pr=${pr}`, "--jq", ".data.repository.pullRequest.closingIssuesReferences.nodes"]);
  return (nodes ?? []).filter((n) => n.repository?.nameWithOwner?.toLowerCase() === repo.toLowerCase()).map((n) => n.number);
}

/**
 * Run the gate. Every read is fatal on error (fail closed). `io` is injectable
 * for tests: { openIssues(repo), prMeta(repo, pr), closingIssues(repo, pr) }.
 */
export function runGate({ repo, pr, event, headRef, maxAgeDays = GATE_MAX_AGE_DAYS, now = Date.now(), io = null }) {
  const x = io ?? {
    openIssues: (r) => ghJson(["issue", "list", "-R", r, "--label", LABEL, "--state", "open", "--limit", "1000", "--json", "number,title,createdAt"]),
    prMeta: (r, n) => {
      const p = ghJson(["api", `repos/${r}/pulls/${n}`]);
      return { body: p.body ?? "", authorLogin: p.user?.login, authorType: p.user?.type, headRepo: p.head?.repo?.full_name, headRef: p.head?.ref };
    },
    closingIssues,
  };
  let issues;
  try {
    issues = x.openIssues(repo);
  } catch (e) {
    throw new Error(`gate: cannot read the open ${LABEL} issues of ${repo}; failing closed: ${String(e?.stderr || e?.message || e)}`);
  }
  // Only a PR whose CI-supplied ref claims a Mergify batch needs the API read;
  // the claim itself is then authenticated from the API response.
  const meta = pr && MERGIFY_REF.test(String(headRef ?? "")) ? x.prMeta(repo, pr) : null;
  const exempt = gatePrNumbers({ repo, pr, event, headRef, meta }).flatMap((n) => x.closingIssues(repo, n));
  const plan = planGate({ issues, now, maxAgeDays, exempt });
  return { plan, report: gateReport(repo, plan, maxAgeDays) };
}

/**
 * Parse the --enforce switch. Only the exact string "true" enforces; unset or
 * empty (an unset repo variable) is report-only; anything else is rejected so a
 * typo never silently disables an intended enforcement.
 */
export function parseEnforce(v) {
  if (v === undefined || v === null || v === "" || v === "false") return false;
  if (v === "true") return true;
  throw new Error(`gate: --enforce must be "true" or "false", got ${JSON.stringify(v)}`);
}

/**
 * Pure outcome of a gate run. `error` is a failure to evaluate (e.g. the issue
 * list is unreadable). Enforced: an error or an overdue issue fails (exit 1,
 * ::error::). Report-only: the same findings become ::warning:: annotations and
 * the summary, and the exit code is 0.
 * Returns { exitCode, annotations: [string], summary: string }.
 */
export function gateOutcome({ repo, plan = null, report = "", error = null, enforce = false, maxAgeDays = GATE_MAX_AGE_DAYS }) {
  const level = enforce ? "error" : "warning";
  const mode = enforce ? "enforced" : "report-only (set the repo variable INTERMITTENT_GATE_ENFORCE=true to enforce)";
  const annotations = [];
  if (error) annotations.push(`::${level}::${String(error?.message ?? error)}`);
  else for (const d of plan.overdue) annotations.push(`::${level}::intermittent-test issue https://github.com/${repo}/issues/${d.number} is older than ${maxAgeDays} days: fix the test or the code, do not retry`);
  const failing = Boolean(error) || !plan.ok;
  const body = error ? `ERROR: ${String(error?.message ?? error)}` : report;
  const summary = `## intermittent-tests (age gate): ${mode}\n\n\`\`\`\n${body}\n\`\`\`\n`;
  return { exitCode: enforce && failing ? 1 : 0, annotations, summary };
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
    const issues = trackedIssues(o.repo);
    processRun(o.repo, o.runId, { dryRun: o.dryRun, issues });
    // Drain: the per-repo concurrency group keeps only one pending watcher, so
    // a burst of failures (of ANY watched workflow) can cancel some. Each
    // watcher re-processes recent failed runs of every watched workflow (the
    // watcher itself is never watched); see drainRuns.
    if (o.drainDays) {
      const since = new Date(Date.now() - Number(o.drainDays) * 86400000).toISOString().slice(0, 10);
      const trigger = ghJson(["api", `repos/${o.repo}/actions/runs/${o.runId}`]).name;
      const workflows = drainWorkflows({ trigger, watchFile: o.watchFile && readFileSync(o.watchFile, "utf8"), list: o.workflows });
      const runs = workflows.flatMap((w) =>
        ghJson(["run", "list", "-R", o.repo, "--status", "failure", "--limit", "100", "--created", `>=${since}`, "--workflow", w, "--json", "databaseId,workflowName"]),
      );
      runs.sort((a, b) => b.databaseId - a.databaseId);
      const failed = drainRuns({ runs, triggerId: o.runId, workflows, process: (id) => processRun(o.repo, id, { dryRun: o.dryRun, issues }) });
      // Drained runs are best effort: a run that can never be processed
      // (expired logs, unfetchable compare) would otherwise fail every watcher
      // run for the whole window. Only the triggering run is fatal.
      if (failed.length) console.error(`::warning::drain: ${failed.length} run(s) could not be processed: ${failed.join(", ")}`);
    }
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
  } else if (o.cmd === "gate") {
    const maxAgeDays = o.maxAgeDays === undefined ? GATE_MAX_AGE_DAYS : Number(o.maxAgeDays);
    const pr = o.pr ? Number(o.pr) : null;
    const enforce = parseEnforce(o.enforce);
    let result;
    try {
      result = runGate({ repo: o.repo, pr, event: o.event, headRef: o.headRef, maxAgeDays });
    } catch (e) {
      result = { error: e };
    }
    const out = gateOutcome({ repo: o.repo, ...result, enforce, maxAgeDays });
    if (result.report) console.log(result.report);
    for (const a of out.annotations) console.error(a);
    if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, out.summary);
    process.exitCode = out.exitCode;
  } else {
    throw new Error(`unknown command ${o.cmd} (run | backfill | list | gate)`);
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
